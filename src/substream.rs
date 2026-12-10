// Copyright 2026 Sigma Prime Pty Ltd.
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the "Software"),
// to deal in the Software without restriction, including without limitation
// the rights to use, copy, modify, merge, publish, distribute, sublicense,
// and/or sell copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, ARISING FROM, OUT OF
// OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use async_channel::{Receiver, Sender, TrySendError};
use asynchronous_codec::Framed;
use futures::{Sink, Stream, StreamExt, channel::oneshot, future::BoxFuture};
use libp2p::{
    PeerId, Stream as Libp2pStream,
    swarm::{ConnectionId, StreamErrorCode},
};

use crate::{
    error_code,
    handler::{CloseReason, Delivery, ObjectPieces, TopicEvent, UnsubscribeReason},
    protocol::{PieceCodec, is_invalid_message, reset_code},
};

/// A per-topic outbound subscription stream.
///
/// Forwards the pieces of one topic read from our subscription stream to the
/// topic's channel, between a [`TopicEvent::Opened`] and a
/// [`TopicEvent::Closed`]. Stops reading while a message waits for room in
/// the channel. Completes once the stream ended and the `Closed` was
/// delivered, or once the channel closed: the application dropped the
/// receiver, unsubscribing from the topic, which resets the stream with
/// [`UNSUBSCRIBE`](error_code::UNSUBSCRIBE).
pub struct Outbound {
    topic: Vec<u8>,
    /// The remote peer of the stream.
    peer_id: PeerId,
    /// The connection the stream is on.
    connection_id: ConnectionId,
    /// The sending half of the topic's channel.
    sender: Sender<TopicEvent>,
    /// Resolves when the channel closes.
    unsubscribed: BoxFuture<'static, ()>,
    /// The message waiting for room in the channel. Resolves to `false` when
    /// the channel closes.
    delivery: Option<BoxFuture<'static, bool>>,
    /// The stream, until it ends.
    framed: Option<Framed<Libp2pStream, PieceCodec>>,
}

impl std::fmt::Debug for Outbound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Outbound")
            .field("topic", &self.topic)
            .field("peer_id", &self.peer_id)
            .field("connection_id", &self.connection_id)
            .field("sender", &self.sender)
            .field("delivering", &self.delivery.is_some())
            .field("framed", &self.framed)
            .finish_non_exhaustive()
    }
}

impl Outbound {
    /// Creates a new `Outbound` stream for a topic.
    ///
    /// `framed` is the negotiated subscription stream to `peer_id` on
    /// `connection_id`. `sender` is a clone of the sending half of the
    /// topic's channel; the stream is reset when the channel closes.
    pub(crate) fn new(
        topic: Vec<u8>,
        peer_id: PeerId,
        connection_id: ConnectionId,
        framed: Framed<Libp2pStream, PieceCodec>,
        sender: Sender<TopicEvent>,
    ) -> Self {
        // `Sender::closed` borrows the sender, so the future owns a clone.
        let watched = sender.clone();
        let mut outbound = Self {
            topic,
            peer_id,
            connection_id,
            sender,
            unsubscribed: Box::pin(async move { watched.closed().await }),
            delivery: None,
            framed: Some(framed),
        };
        outbound.deliver(TopicEvent::Opened {
            peer_id,
            connection_id,
        });
        outbound
    }

    /// Delivers `event` on the topic's channel, or keeps it until the channel
    /// has room.
    fn deliver(&mut self, event: TopicEvent) {
        match self.sender.try_send(event) {
            Ok(()) => {}
            // Stop reading until the application makes room.
            Err(TrySendError::Full(event)) => {
                let sender = self.sender.clone();
                self.delivery = Some(Box::pin(async move { sender.send(event).await.is_ok() }));
            }
            Err(TrySendError::Closed(_)) => self.unsubscribe(),
        }
    }

    /// The channel closed: the application unsubscribed. Drops the message
    /// waiting for room and resets the stream, telling the remote that we
    /// unsubscribe.
    fn unsubscribe(&mut self) {
        tracing::debug!(topic = ?self.topic, "Receive channel closed");
        self.delivery = None;
        self.close(Some(error_code::UNSUBSCRIBE));
    }

    /// The stream ended: closes it and tells the application why.
    ///
    /// Resets the stream with `code`, unless the remote ended it itself.
    fn end(&mut self, code: Option<StreamErrorCode>, reason: CloseReason) {
        self.close(code);
        self.deliver(TopicEvent::Closed {
            peer_id: self.peer_id,
            connection_id: self.connection_id,
            reason,
        });
    }

    /// Ends the stream, unless it ended already: resets it with `code`, or
    /// drops it.
    fn close(&mut self, code: Option<StreamErrorCode>) {
        if let (Some(framed), Some(code)) = (self.framed.take(), code) {
            framed.into_inner().reset(code);
        }
    }

    /// Ends the stream with its connection.
    ///
    /// Returns the delivery of the events the application is still owed: the
    /// message waiting for room, and the `Closed` if the stream had not ended
    /// yet.
    pub(crate) fn into_delivery(self) -> Option<Delivery> {
        if self.sender.is_closed() {
            return None;
        }
        let closed = self.framed.is_some().then_some(TopicEvent::Closed {
            peer_id: self.peer_id,
            connection_id: self.connection_id,
            reason: CloseReason::ConnectionClosed,
        });
        let Self {
            sender, delivery, ..
        } = self;
        if delivery.is_none() && closed.is_none() {
            return None;
        }
        Some(Delivery(Box::pin(async move {
            if let Some(delivery) = delivery
                && !delivery.await
            {
                return;
            }
            if let Some(closed) = closed {
                let _ = sender.send(closed).await;
            }
        })))
    }
}

impl Future for Outbound {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        loop {
            // Deliver the message waiting for room first: nothing is read
            // until it is delivered.
            if let Some(delivery) = &mut this.delivery {
                match delivery.as_mut().poll(cx) {
                    Poll::Ready(true) => this.delivery = None,
                    Poll::Ready(false) => this.unsubscribe(),
                    Poll::Pending => return Poll::Pending,
                }
            }

            // The application dropped the receiver: reset the stream without
            // waiting for the next piece.
            if this.framed.is_some() && this.unsubscribed.as_mut().poll(cx).is_ready() {
                this.unsubscribe();
            }

            // Done once the stream ended and its `Closed` is delivered.
            let Some(framed) = &mut this.framed else {
                return Poll::Ready(());
            };

            match framed.poll_next_unpin(cx) {
                Poll::Ready(Some(Ok(pieces))) => this.deliver(TopicEvent::Pieces {
                    peer_id: this.peer_id,
                    connection_id: this.connection_id,
                    pieces: pieces.into(),
                }),
                Poll::Ready(Some(Err(err))) => {
                    if let Some(code) = reset_code(&err) {
                        tracing::debug!(topic = ?this.topic, %code, "Remote reset outbound stream");
                        let reason = if code == error_code::NOT_INTERESTED {
                            CloseReason::NotInterested
                        } else {
                            CloseReason::Reset(code)
                        };
                        this.end(None, reason);
                    } else if is_invalid_message(&err) {
                        tracing::debug!(topic = ?this.topic, "Failed to decode piece: {err}");
                        this.end(
                            Some(StreamErrorCode::PROTOCOL_VIOLATION),
                            CloseReason::InvalidMessage,
                        );
                    } else {
                        tracing::debug!(topic = ?this.topic, "Outbound stream error: {err}");
                        this.end(None, CloseReason::Error);
                    }
                }
                // The peer closed the stream.
                Poll::Ready(None) => this.end(None, CloseReason::Finished),
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

/// Queues object pieces for a remote peer subscribed to a topic.
///
/// Handed to the application for every remote subscription. The pieces are
/// written to the subscription stream the peer opened. Holds up to
/// [`Config::max_send_queue_limit`](crate::config::Config::max_send_queue_limit)
/// messages.
///
/// Dropping every clone of the sender ends the subscription: once the queued
/// pieces are written, our half of the stream is closed. The stream is not
/// reset, so the queued pieces still reach the peer, which then sees the
/// stream end with [`CloseReason::Finished`]. The stream is not opened again
/// on the connection, so keep the sender for as long as there may be pieces
/// to send.
pub type PieceSender = Sender<ObjectPieces>;

/// The end of a remote subscription's stream.
pub struct InboundEnd {
    /// The topic the remote had subscribed to.
    pub(crate) topic: Vec<u8>,
    /// The id the stream's [`Inbound`] was created with.
    pub(crate) id: u64,
    /// Why the stream ended.
    pub(crate) reason: UnsubscribeReason,
}

/// A per-topic inbound stream writer.
///
/// Reads the messages of one topic from its channel and writes them to the
/// subscription stream the remote peer opened for that topic. The future
/// completes when the remote resets the stream, a newer stream for the topic
/// replaces it, every sender of the channel is dropped, or a write fails.
pub struct Inbound {
    topic: Vec<u8>,
    /// Tells the stream apart from the others the remote opens for the topic.
    id: u64,
    receiver: Pin<Box<Receiver<ObjectPieces>>>,
    /// The stream, until it ends.
    framed: Option<Framed<Libp2pStream, PieceCodec>>,
    /// Resolves when a newer stream for the topic replaces this one: its
    /// sending half is dropped.
    replaced: oneshot::Receiver<Infallible>,
    /// Whether the remote closed its half of the stream.
    read_closed: bool,
    state: InboundState,
}

impl Inbound {
    /// Creates a new `Inbound` stream writer for a topic.
    ///
    /// `receiver` is the channel with the messages to send on `topic`.
    /// `framed` is the subscription stream the remote peer opened. Dropping
    /// the sending half of `replaced` resets the stream in favour of a newer
    /// one for the topic.
    pub(crate) fn new(
        topic: Vec<u8>,
        id: u64,
        receiver: Receiver<ObjectPieces>,
        framed: Framed<Libp2pStream, PieceCodec>,
        replaced: oneshot::Receiver<Infallible>,
    ) -> Self {
        Self {
            topic,
            id,
            receiver: Box::pin(receiver),
            framed: Some(framed),
            replaced,
            read_closed: false,
            state: InboundState::WaitingMessage,
        }
    }

    /// Drives the stream until it ends.
    ///
    /// Returns why it ended, and the error code to reset it with, unless the
    /// remote ended it itself or we closed our half of it.
    fn poll_end(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<(Option<StreamErrorCode>, UnsubscribeReason)> {
        // The stream ended already.
        let Some(framed) = &mut self.framed else {
            return Poll::Pending;
        };
        let mut framed = Pin::new(framed);

        if Pin::new(&mut self.replaced).poll(cx).is_ready() {
            tracing::debug!(topic = ?self.topic, "Inbound stream replaced by a newer one");
            return Poll::Ready((Some(StreamErrorCode::NO_ERROR), UnsubscribeReason::Replaced));
        }

        // The remote sends nothing after subscribing: its half of the stream
        // only tells us when it resets the stream.
        if !self.read_closed {
            match framed.as_mut().poll_next(cx) {
                // The remote closed its half of the stream, which is not an
                // unsubscription: it resets the stream for that. From here
                // on, a write is what tells us about the reset.
                Poll::Ready(None) => {
                    tracing::debug!(topic = ?self.topic, "Remote closed its half of inbound stream");
                    self.read_closed = true;
                }
                Poll::Ready(Some(Ok(_))) => {
                    tracing::debug!(topic = ?self.topic, "Unexpected message on inbound stream");
                    return Poll::Ready((
                        Some(StreamErrorCode::PROTOCOL_VIOLATION),
                        UnsubscribeReason::ProtocolViolation,
                    ));
                }
                Poll::Ready(Some(Err(err))) if is_invalid_message(&err) => {
                    tracing::debug!(topic = ?self.topic, "Invalid data on inbound stream: {err}");
                    return Poll::Ready((
                        Some(StreamErrorCode::PROTOCOL_VIOLATION),
                        UnsubscribeReason::ProtocolViolation,
                    ));
                }
                Poll::Ready(Some(Err(err))) => {
                    return Poll::Ready((None, self.failed(err)));
                }
                Poll::Pending => {}
            }
        }

        loop {
            let state = std::mem::replace(&mut self.state, InboundState::Poisoned);
            match state {
                InboundState::WaitingMessage => match self.receiver.as_mut().poll_next(cx) {
                    Poll::Ready(Some(message)) => {
                        self.state = InboundState::WaitingReady { message };
                    }
                    // The channel is closed and drained: the application
                    // dropped the senders. Every queued piece is written by
                    // now, so close our half of the stream rather than reset
                    // it: a reset may discard the pieces still in flight.
                    Poll::Ready(None) => {
                        tracing::debug!(topic = ?self.topic, "Send channel closed");
                        self.state = InboundState::Closing;
                    }
                    Poll::Pending => {
                        self.state = InboundState::WaitingMessage;
                        return Poll::Pending;
                    }
                },
                InboundState::WaitingReady { message } => {
                    match Sink::poll_ready(framed.as_mut(), cx) {
                        Poll::Ready(Ok(())) => {
                            match Sink::start_send(framed.as_mut(), message.into()) {
                                Ok(()) => self.state = InboundState::Flushing,
                                Err(err) => return Poll::Ready((None, self.failed(err))),
                            }
                        }
                        Poll::Ready(Err(err)) => return Poll::Ready((None, self.failed(err))),
                        Poll::Pending => {
                            self.state = InboundState::WaitingReady { message };
                            return Poll::Pending;
                        }
                    }
                }
                InboundState::Flushing => match Sink::poll_flush(framed.as_mut(), cx) {
                    Poll::Ready(Ok(())) => self.state = InboundState::WaitingMessage,
                    Poll::Ready(Err(err)) => return Poll::Ready((None, self.failed(err))),
                    Poll::Pending => {
                        self.state = InboundState::Flushing;
                        return Poll::Pending;
                    }
                },
                InboundState::Closing => match Sink::poll_close(framed.as_mut(), cx) {
                    Poll::Ready(result) => {
                        // The subscription ends either way: the application
                        // dropped the senders.
                        if let Err(err) = result {
                            tracing::debug!(topic = ?self.topic, "Failed to close inbound stream: {err}");
                        }
                        return Poll::Ready((None, UnsubscribeReason::SenderDropped));
                    }
                    Poll::Pending => {
                        self.state = InboundState::Closing;
                        return Poll::Pending;
                    }
                },
                InboundState::Poisoned => {
                    panic!("entered poisoned inbound stream state")
                }
            }
        }
    }

    /// Why the stream ended, given the error a read or a write failed with.
    fn failed(&self, err: prost_codec::Error) -> UnsubscribeReason {
        match reset_code(&err) {
            Some(code) => {
                tracing::debug!(topic = ?self.topic, %code, "Remote reset inbound stream");
                if code == error_code::UNSUBSCRIBE {
                    UnsubscribeReason::Unsubscribed
                } else {
                    UnsubscribeReason::Reset(code)
                }
            }
            None => {
                tracing::debug!(topic = ?self.topic, "Inbound stream error: {err}");
                UnsubscribeReason::Error
            }
        }
    }
}

enum InboundState {
    /// Waiting for the next message from the channel.
    WaitingMessage,
    /// A message was received; watching for sink readiness.
    WaitingReady { message: ObjectPieces },
    /// A message was accepted; the sink is flushing it.
    Flushing,
    /// Every sender was dropped and the queued messages are written; closing
    /// our half of the stream.
    Closing,
    /// Temporary state used during state transitions.
    Poisoned,
}

impl Future for Inbound {
    type Output = InboundEnd;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let (code, reason) = futures::ready!(this.poll_end(cx));

        // Reset the stream with the error code, or drop it.
        if let (Some(framed), Some(code)) = (this.framed.take(), code) {
            framed.into_inner().reset(code);
        }
        // The senders learn that the subscription ended.
        this.receiver.close();

        Poll::Ready(InboundEnd {
            topic: std::mem::take(&mut this.topic),
            id: this.id,
            reason,
        })
    }
}
