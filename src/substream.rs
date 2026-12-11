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
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

use async_channel::{Sender, TrySendError};
use futures::{AsyncWriteExt, Sink, Stream, StreamExt, future::BoxFuture};
use libp2p::{PeerId, Stream as Libp2pStream, core::protocol_io::ObjectPath, swarm::ConnectionId};

use crate::{
    config::ReceiveObserver,
    handler::{Delivery, ObjectPieces, TopicEvent},
    protocol::PieceStream,
    sender::PieceReceiver,
};

/// A per-topic outbound subscription stream.
///
/// Forwards the pieces of one topic read from our subscription stream to the
/// topic's channel, between a [`TopicEvent::Opened`] and a
/// [`TopicEvent::Closed`]. Stops reading while a message waits for room in
/// the channel. Completes once the stream ended and the `Closed` was
/// delivered, or once the channel closed and the stream with it: the
/// application dropped the receiver, unsubscribing from the topic.
pub struct Outbound {
    topic: Vec<u8>,
    /// The remote peer of the stream.
    peer_id: PeerId,
    /// The connection the stream is on.
    connection_id: ConnectionId,
    /// The sending half of the topic's channel.
    sender: Sender<TopicEvent>,
    receive_observer: Option<ReceiveObserver>,
    /// Resolves when the channel closes.
    unsubscribed: BoxFuture<'static, ()>,
    /// The message waiting for room in the channel. Resolves to `false` when
    /// the channel closes.
    delivery: Option<BoxFuture<'static, bool>>,
    state: OutboundState,
}

impl std::fmt::Debug for Outbound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Outbound")
            .field("topic", &self.topic)
            .field("peer_id", &self.peer_id)
            .field("connection_id", &self.connection_id)
            .field("sender", &self.sender)
            .field("delivering", &self.delivery.is_some())
            .field("state", &self.state)
            .finish_non_exhaustive()
    }
}

impl Outbound {
    /// Creates a new `Outbound` stream for a topic.
    ///
    /// `framed` is the negotiated subscription stream to `peer_id` on
    /// `connection_id`. `sender` is a clone of the sending half of the
    /// topic's channel; the stream closes when the channel closes.
    pub(crate) fn new(
        topic: Vec<u8>,
        peer_id: PeerId,
        connection_id: ConnectionId,
        framed: PieceStream<Libp2pStream>,
        sender: Sender<TopicEvent>,
        receive_observer: Option<ReceiveObserver>,
    ) -> Self {
        // `Sender::closed` borrows the sender, so the future owns a clone.
        let watched = sender.clone();
        let mut outbound = Self {
            topic,
            peer_id,
            connection_id,
            sender,
            receive_observer,
            unsubscribed: Box::pin(async move { watched.closed().await }),
            delivery: None,
            state: OutboundState::Active(framed),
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
    /// waiting for room and closes the stream quietly.
    fn unsubscribe(&mut self) {
        tracing::debug!(topic = ?self.topic, "Receive channel closed");
        self.delivery = None;
        self.close_stream();
    }

    /// The stream ended: closes it and tells the application.
    fn end(&mut self) {
        self.close_stream();
        self.deliver(TopicEvent::Closed {
            peer_id: self.peer_id,
            connection_id: self.connection_id,
        });
    }

    /// Starts closing the stream, unless it is closing already.
    fn close_stream(&mut self) {
        self.state = match std::mem::replace(&mut self.state, OutboundState::Closed) {
            OutboundState::Active(framed) => OutboundState::closing(framed),
            state => state,
        };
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
        let closed = matches!(self.state, OutboundState::Active(_)).then_some(TopicEvent::Closed {
            peer_id: self.peer_id,
            connection_id: self.connection_id,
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

/// State machine for a single outbound topic stream.
pub enum OutboundState {
    /// The stream is open and receiving pieces.
    Active(PieceStream<Libp2pStream>),
    /// The stream is being closed.
    Closing(BoxFuture<'static, Result<(), std::io::Error>>),
    /// The stream is closed.
    Closed,
}

impl OutboundState {
    /// Starts closing the stream behind `framed`.
    fn closing(framed: PieceStream<Libp2pStream>) -> Self {
        let mut stream = framed.into_inner();
        Self::Closing(Box::pin(async move { stream.close().await }))
    }
}

impl std::fmt::Debug for OutboundState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Active(arg0) => f.debug_tuple("Active").field(arg0).finish(),
            Self::Closing(_) => f.debug_tuple("Closing").finish(),
            Self::Closed => f.debug_tuple("Closed").finish(),
        }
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
                    Poll::Pending => {}
                }
            }

            match &mut this.state {
                OutboundState::Active(framed) => {
                    if this.delivery.is_some() {
                        return Poll::Pending;
                    }

                    // The application dropped the receiver: close the stream
                    // without waiting for the next piece.
                    if this.unsubscribed.as_mut().poll(cx).is_ready() {
                        this.unsubscribe();
                        continue;
                    }

                    match framed.poll_next_unpin(cx) {
                        Poll::Ready(Some(Ok(pieces))) => {
                            let pieces: ObjectPieces = pieces.into();
                            if let Some(observe) = this.receive_observer {
                                observe(
                                    &this.topic,
                                    pieces.pieces.as_ref().map_or(0, bytes::Bytes::len),
                                    pieces.metadata.as_ref().map_or(0, bytes::Bytes::len),
                                    pieces.object_id.len(),
                                );
                            }
                            this.deliver(TopicEvent::Pieces {
                                peer_id: this.peer_id,
                                connection_id: this.connection_id,
                                pieces,
                            });
                        }

                        Poll::Ready(Some(Err(err))) => {
                            // TODO: Report a protocol violation when data is invalid?
                            tracing::debug!("Failed to decode piece: {err}");
                            this.end();
                        }
                        // The peer closed the stream.
                        Poll::Ready(None) => this.end(),
                        Poll::Pending => return Poll::Pending,
                    }
                }
                OutboundState::Closing(closing) => {
                    let Poll::Ready(result) = closing.as_mut().poll(cx) else {
                        return Poll::Pending;
                    };
                    if let Err(err) = result {
                        tracing::debug!("Error closing outbound stream: {err}");
                    }
                    this.state = OutboundState::Closed;
                }
                // Done once the `Closed` is delivered.
                OutboundState::Closed if this.delivery.is_some() => return Poll::Pending,
                OutboundState::Closed => return Poll::Ready(()),
            }
        }
    }
}

/// A per-topic inbound stream writer.
///
/// Writes the messages of one topic to the subscription stream the remote
/// peer opened for that topic. Each message is taken from the
/// [`PieceReceiver`] only once the stream accepts it, so that it carries the
/// metadata that is current by then, rather than when the one before it was
/// written. The future completes with the topic when the remote closes its
/// half of the stream, every sender is dropped, or a write fails.
pub struct Inbound {
    topic: Vec<u8>,
    receiver: PieceReceiver,
    framed: Pin<Box<PieceStream<Libp2pStream>>>,
    state: InboundState,
}

impl Inbound {
    /// Creates a new `Inbound` stream writer for a topic.
    ///
    /// `receiver` yields the messages to send on `topic`. `framed` is the
    /// subscription stream the remote peer opened.
    pub(crate) fn new(
        topic: Vec<u8>,
        receiver: PieceReceiver,
        framed: PieceStream<Libp2pStream>,
    ) -> Self {
        Self {
            topic,
            receiver,
            framed: Box::pin(framed),
            state: InboundState::Idle,
        }
    }

    /// Ends the writer.
    fn close(&mut self) -> Poll<Vec<u8>> {
        self.state = InboundState::Closed;
        Poll::Ready(self.topic.clone())
    }
}

enum InboundState {
    /// Nothing is being written: waiting for the next message.
    Idle,
    /// A message was accepted; the sink is flushing it.
    Flushing,
    /// The writer ended.
    Closed,
}

impl Future for Inbound {
    type Output = Vec<u8>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        // The remote sends nothing after subscribing: its half of the stream
        // only ends when it unsubscribes or the stream fails.
        if !matches!(this.state, InboundState::Closed)
            && let Poll::Ready(read) = this.framed.as_mut().poll_next(cx)
        {
            match read {
                None => tracing::debug!(topic = ?this.topic, "Remote closed inbound stream"),
                Some(Ok(_)) => {
                    tracing::debug!(topic = ?this.topic, "Unexpected message on inbound stream")
                }
                Some(Err(err)) => {
                    tracing::debug!(topic = ?this.topic, "Inbound stream error: {err}")
                }
            }
            return this.close();
        }

        loop {
            match this.state {
                InboundState::Idle => {
                    // The message is only taken once the sink accepts it.
                    match Sink::poll_ready(this.framed.as_mut(), cx) {
                        Poll::Ready(Ok(())) => {}
                        Poll::Ready(Err(err)) => {
                            tracing::debug!(topic = ?this.topic, "Inbound stream error: {err}");
                            return this.close();
                        }
                        Poll::Pending => return Poll::Pending,
                    }
                    match this.receiver.poll_next_unpin(cx) {
                        Poll::Ready(Some(message)) => {
                            let owner = this.framed.frame_owner(
                                ObjectPath::WagglePiece,
                                &this.topic,
                                &message.object_id,
                            );
                            let partition = this.framed.reclaim_partition();
                            this.framed.codec_mut().prepare_frame(owner, partition);
                            if let Err(err) = Sink::start_send(this.framed.as_mut(), message.into())
                            {
                                tracing::debug!(
                                    topic = ?this.topic,
                                    "Failed to send message on inbound stream: {err}"
                                );
                                return this.close();
                            }
                            // One frame is encoded and flushed before taking the next message.
                            let frame = this.framed.codec_mut().take_frame();
                            this.framed.arm(frame);
                            let partition = this.framed.codec_mut().take_partition();
                            this.framed.arm_partition(partition);
                            this.state = InboundState::Flushing;
                        }
                        // Every sender was dropped, and all they sent is
                        // written: the local side stopped it.
                        Poll::Ready(None) => {
                            tracing::debug!(topic = ?this.topic, "Outbound channel closed");
                            return this.close();
                        }
                        Poll::Pending => return Poll::Pending,
                    }
                }
                InboundState::Flushing => match Sink::poll_flush(this.framed.as_mut(), cx) {
                    Poll::Ready(Ok(())) => this.state = InboundState::Idle,
                    Poll::Ready(Err(err)) => {
                        tracing::debug!(
                            topic = ?this.topic,
                            "Failed to flush inbound stream: {err}"
                        );
                        return this.close();
                    }
                    Poll::Pending => return Poll::Pending,
                },
                InboundState::Closed => return Poll::Ready(this.topic.clone()),
            }
        }
    }
}
