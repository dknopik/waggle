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
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
// DEALINGS IN THE SOFTWARE.

//! What the application sends to one remote peer subscribed to a topic: a
//! queue of pieces, and next to it the current metadata of each object.

use std::{
    collections::{BTreeMap, HashMap},
    num::NonZeroUsize,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Context, Poll},
};

use async_channel::{Receiver, Sender, TrySendError};
use bytes::Bytes;
use futures::{Stream, task::AtomicWaker};

use crate::handler::ObjectPieces;

/// Creates the two halves of what is sent to one remote peer on one topic.
///
/// The queue holds the pieces of up to `max_send_queue_limit` messages, and
/// the metadata of up to `max_pending_metadata` objects waits to be sent, see
/// [`Config`](crate::config::Config).
///
/// The behaviour creates one for every remote subscription, hands the
/// [`PieceSender`] to the application, and writes what the [`PieceReceiver`]
/// yields to the subscription stream. An application can create one of its
/// own to test what it sends without a swarm.
pub fn piece_channel(
    max_send_queue_limit: NonZeroUsize,
    max_pending_metadata: NonZeroUsize,
) -> (PieceSender, PieceReceiver) {
    let (sender, receiver) = async_channel::bounded(max_send_queue_limit.get());
    let metadata = Arc::new(MetadataStore::new(max_pending_metadata));
    (
        PieceSender {
            queue: sender,
            metadata: metadata.clone(),
        },
        PieceReceiver {
            queue: Box::pin(receiver),
            head: None,
            queue_closed: false,
            metadata,
        },
    )
}

/// The subscription ended: the peer unsubscribed, the stream failed, or the
/// connection closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("the subscription ended")]
pub struct SubscriptionClosed;

/// Sends the pieces and the metadata of objects to a remote peer subscribed
/// to a topic.
///
/// Handed to the application for every remote subscription. What it takes is
/// written to the subscription stream the peer opened:
///
/// - The pieces are queued, and sent in order. The queue holds up to
///   [`Config::max_send_queue_limit`](crate::config::Config::max_send_queue_limit) messages.
/// - The metadata is not queued. Next to the queue, the sender keeps the current metadata of each
///   object, until it is sent: updating it replaces what was not sent yet. It is read as late as
///   possible, right before it is written to the stream, so the peer is never told something
///   outdated, however long the queue is. The metadata of an object goes along with the next pieces
///   of that object, or on its own ahead of the queued pieces of other objects.
///
/// The subscription lasts until every clone of the sender is dropped. What
/// was queued and the metadata that was not sent yet are still sent then.
#[derive(Clone)]
pub struct PieceSender {
    queue: Sender<(Bytes, Bytes)>,
    metadata: Arc<MetadataStore>,
}

impl PieceSender {
    /// Queues `pieces` of the object `object_id` for the peer.
    ///
    /// They are sent after the pieces queued before, along with the metadata
    /// of the object, if any is waiting to be sent by then.
    ///
    /// Fails if the queue is full or the subscription ended, and returns
    /// `object_id` and `pieces`.
    pub fn try_send(
        &self,
        object_id: Bytes,
        pieces: Bytes,
    ) -> Result<(), TrySendError<(Bytes, Bytes)>> {
        self.queue.try_send((object_id, pieces))
    }

    /// Updates the metadata of the object `object_id` that is to be sent to
    /// the peer.
    ///
    /// `update` gets the metadata of the object that was not sent yet, or
    /// `None` if there is none: none was set, or it was sent since. What it
    /// leaves there is sent in its place, and `None` sends nothing. Returns
    /// what `update` returns.
    ///
    /// Metadata that is not sent yet is replaced, so it has to describe a
    /// state rather than a change to it. `update` can carry over what must
    /// not be lost from the metadata it replaces.
    ///
    /// The metadata of at most
    /// [`Config::max_pending_metadata`](crate::config::Config::max_pending_metadata)
    /// objects waits to be sent. Beyond that, the metadata of the object that
    /// waited the longest is dropped.
    ///
    /// `update` runs while the metadata is locked: it must be quick, and must
    /// not use this sender or its clones.
    ///
    /// Fails without calling `update` if the subscription ended.
    pub fn update_metadata<R>(
        &self,
        object_id: Bytes,
        update: impl FnOnce(&mut Option<Bytes>) -> R,
    ) -> Result<R, SubscriptionClosed> {
        if self.queue.is_closed() {
            return Err(SubscriptionClosed);
        }
        Ok(self.metadata.update(object_id, update))
    }

    /// The number of messages in the queue.
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    /// Whether the queue is empty.
    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Whether the queue is full.
    pub fn is_full(&self) -> bool {
        self.queue.is_full()
    }

    /// The number of objects whose metadata waits to be sent.
    pub fn pending_metadata(&self) -> usize {
        self.metadata.len()
    }

    /// Whether the subscription ended.
    pub fn is_closed(&self) -> bool {
        self.queue.is_closed()
    }
}

impl std::fmt::Debug for PieceSender {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PieceSender")
            .field("queued", &self.len())
            .field("pending_metadata", &self.pending_metadata())
            .field("closed", &self.is_closed())
            .finish()
    }
}

/// Yields the messages to write to the subscription stream of a remote peer,
/// from what the application handed to the [`PieceSender`]s.
///
/// Each message is put together when it is taken, so that it carries the
/// current metadata:
///
/// 1. The metadata of the objects other than the one whose pieces are next in the queue, each in a
///    message of its own, the one that waited the longest first. It does not wait for the queue to
///    drain.
/// 2. The next pieces in the queue, along with the metadata of their object.
///
/// Ends once every sender is dropped and everything was taken.
pub struct PieceReceiver {
    queue: Pin<Box<Receiver<(Bytes, Bytes)>>>,
    /// The next pieces, taken off the queue to know their object, while the
    /// metadata of other objects is sent first.
    head: Option<(Bytes, Bytes)>,
    /// Whether every sender was dropped and the queue is drained.
    queue_closed: bool,
    metadata: Arc<MetadataStore>,
}

impl Stream for PieceReceiver {
    type Item = ObjectPieces;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();

        if this.head.is_none() && !this.queue_closed {
            match this.queue.as_mut().poll_next(cx) {
                Poll::Ready(Some(pieces)) => this.head = Some(pieces),
                Poll::Ready(None) => this.queue_closed = true,
                Poll::Pending => {}
            }
        }

        // Registered before looking at the metadata, so that an update made
        // right after wakes us.
        this.metadata.waker.register(cx.waker());

        let head_object = this.head.as_ref().map(|(object_id, _)| object_id.as_ref());
        if let Some((object_id, metadata)) = this.metadata.take_oldest(head_object) {
            return Poll::Ready(Some(ObjectPieces {
                object_id,
                metadata: Some(metadata),
                pieces: None,
            }));
        }
        if let Some((object_id, pieces)) = this.head.take() {
            return Poll::Ready(Some(ObjectPieces {
                metadata: this.metadata.take(&object_id),
                object_id,
                pieces: Some(pieces),
            }));
        }

        if this.queue_closed {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}

impl std::fmt::Debug for PieceReceiver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PieceReceiver")
            .field("queued", &self.queue.len())
            .field("pending_metadata", &self.metadata.len())
            .field("queue_closed", &self.queue_closed)
            .finish_non_exhaustive()
    }
}

/// The metadata of each object that waits to be sent to a peer.
///
/// Written by the application through the [`PieceSender`]s, and emptied by
/// the [`PieceReceiver`], which is woken when an object gets an entry.
struct MetadataStore {
    state: Mutex<MetadataState>,
    /// Wakes the receiver.
    waker: AtomicWaker,
    /// The number of objects whose metadata can wait at once.
    capacity: NonZeroUsize,
}

#[derive(Default)]
struct MetadataState {
    /// The metadata of each object, with the key of the object in `order`.
    entries: HashMap<Bytes, (u64, Bytes)>,
    /// The objects in the order they got their entry: the lower the key, the
    /// longer the metadata waited. Replacing the metadata keeps the key, so
    /// an object that is updated over and over is not passed over.
    order: BTreeMap<u64, Bytes>,
    /// The key of the next entry in `order`.
    next_key: u64,
}

impl MetadataStore {
    fn new(capacity: NonZeroUsize) -> Self {
        Self {
            state: Mutex::default(),
            waker: AtomicWaker::new(),
            capacity,
        }
    }

    /// Nothing is left half done if `update` panics, see `Self::update`, so
    /// the state is fine to use after that.
    fn lock(&self) -> MutexGuard<'_, MetadataState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn len(&self) -> usize {
        self.lock().entries.len()
    }

    /// Lets `update` change the metadata of `object_id` that waits to be
    /// sent, see [`PieceSender::update_metadata`].
    fn update<R>(&self, object_id: Bytes, update: impl FnOnce(&mut Option<Bytes>) -> R) -> R {
        let mut state = self.lock();
        let (key, mut metadata) = match state.entries.get(&object_id) {
            Some((key, metadata)) => (Some(*key), Some(metadata.clone())),
            None => (None, None),
        };
        // On a copy: the state is only changed once `update` returned.
        let result = update(&mut metadata);

        match (key, metadata) {
            (Some(key), Some(metadata)) => {
                state.entries.insert(object_id, (key, metadata));
            }
            (Some(key), None) => {
                state.entries.remove(&object_id);
                state.order.remove(&key);
            }
            (None, Some(metadata)) => {
                let key = state.next_key;
                state.next_key = key.wrapping_add(1);
                state.order.insert(key, object_id.clone());
                state.entries.insert(object_id, (key, metadata));

                if state.entries.len() > self.capacity.get()
                    && let Some((_, evicted)) = state.order.pop_first()
                {
                    state.entries.remove(&evicted);
                    tracing::debug!(object_id = ?evicted, "Too much metadata waits, dropped the oldest");
                }
                drop(state);
                // The receiver only sleeps while nothing waits, so it is up
                // already when an entry is replaced.
                self.waker.wake();
            }
            (None, None) => {}
        }
        result
    }

    /// Takes the metadata of `object_id`, if any waits.
    fn take(&self, object_id: &[u8]) -> Option<Bytes> {
        let mut state = self.lock();
        let (key, metadata) = state.entries.remove(object_id)?;
        state.order.remove(&key);
        Some(metadata)
    }

    /// Takes the metadata that waited the longest, of an object other than
    /// `except`. Returns the object and its metadata.
    fn take_oldest(&self, except: Option<&[u8]>) -> Option<(Bytes, Bytes)> {
        let mut state = self.lock();
        let key = state
            .order
            .iter()
            .find(|(_, object_id)| except != Some(object_id.as_ref()))
            .map(|(key, _)| *key)?;
        let object_id = state.order.remove(&key)?;
        let (_, metadata) = state.entries.remove(&object_id)?;
        Some((object_id, metadata))
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::atomic::{AtomicUsize, Ordering},
        task::{Wake, Waker},
    };

    use futures::{FutureExt, StreamExt};

    use super::*;

    fn channel(queue: usize, metadata: usize) -> (PieceSender, PieceReceiver) {
        piece_channel(
            NonZeroUsize::new(queue).unwrap(),
            NonZeroUsize::new(metadata).unwrap(),
        )
    }

    fn bytes(content: &'static str) -> Bytes {
        Bytes::from_static(content.as_bytes())
    }

    fn set(sender: &PieceSender, object_id: &'static str, metadata: &'static str) {
        sender
            .update_metadata(bytes(object_id), |pending| *pending = Some(bytes(metadata)))
            .unwrap();
    }

    fn message(
        object_id: &'static str,
        metadata: Option<&'static str>,
        pieces: Option<&'static str>,
    ) -> Option<ObjectPieces> {
        Some(ObjectPieces {
            object_id: bytes(object_id),
            metadata: metadata.map(bytes),
            pieces: pieces.map(bytes),
        })
    }

    /// The next message, or `None` if there is none right now.
    fn next(receiver: &mut PieceReceiver) -> Option<ObjectPieces> {
        receiver.next().now_or_never().flatten()
    }

    #[test]
    fn metadata_goes_along_with_the_pieces_of_its_object() {
        let (sender, mut receiver) = channel(10, 10);
        sender.try_send(bytes("a"), bytes("1")).unwrap();
        sender.try_send(bytes("a"), bytes("2")).unwrap();
        set(&sender, "a", "have 1");

        assert_eq!(next(&mut receiver), message("a", Some("have 1"), Some("1")));
        // The metadata is sent once.
        assert_eq!(next(&mut receiver), message("a", None, Some("2")));
        assert_eq!(next(&mut receiver), None);
        assert_eq!(sender.pending_metadata(), 0);
    }

    #[test]
    fn metadata_is_sent_alone_when_no_pieces_of_its_object_are_next() {
        let (sender, mut receiver) = channel(10, 10);
        set(&sender, "a", "have 1");
        assert_eq!(next(&mut receiver), message("a", Some("have 1"), None));
        assert_eq!(next(&mut receiver), None);
    }

    #[test]
    fn metadata_of_other_objects_goes_ahead_of_the_queue() {
        let (sender, mut receiver) = channel(10, 10);
        sender.try_send(bytes("a"), bytes("1")).unwrap();
        sender.try_send(bytes("b"), bytes("2")).unwrap();
        set(&sender, "b", "have b");
        set(&sender, "c", "have c");
        set(&sender, "a", "have a");

        // The metadata of the objects whose pieces are not next first, the
        // one that waited the longest ahead.
        assert_eq!(next(&mut receiver), message("b", Some("have b"), None));
        assert_eq!(next(&mut receiver), message("c", Some("have c"), None));
        assert_eq!(next(&mut receiver), message("a", Some("have a"), Some("1")));
        assert_eq!(next(&mut receiver), message("b", None, Some("2")));
        assert_eq!(next(&mut receiver), None);
    }

    #[test]
    fn metadata_is_read_when_the_message_is_taken() {
        let (sender, mut receiver) = channel(10, 10);
        sender.try_send(bytes("a"), bytes("1")).unwrap();
        sender.try_send(bytes("a"), bytes("2")).unwrap();
        assert_eq!(next(&mut receiver), message("a", None, Some("1")));

        // Set after the pieces were queued, and still sent with them.
        set(&sender, "a", "have 2");
        assert_eq!(next(&mut receiver), message("a", Some("have 2"), Some("2")));
    }

    #[test]
    fn unsent_metadata_is_replaced() {
        let (sender, mut receiver) = channel(10, 10);
        set(&sender, "a", "have 1");
        set(&sender, "b", "have b");

        // The update sees what was not sent yet, and what it returns is
        // handed back.
        let replaced = sender
            .update_metadata(bytes("a"), |pending| pending.replace(bytes("have 2")))
            .unwrap();
        assert_eq!(replaced, Some(bytes("have 1")));
        assert_eq!(sender.pending_metadata(), 2);

        // Replacing the metadata keeps its place.
        assert_eq!(next(&mut receiver), message("a", Some("have 2"), None));
        assert_eq!(next(&mut receiver), message("b", Some("have b"), None));
        assert_eq!(next(&mut receiver), None);

        // Nothing is left to replace once it is sent.
        let replaced = sender
            .update_metadata(bytes("a"), |pending| pending.replace(bytes("have 3")))
            .unwrap();
        assert_eq!(replaced, None);
        assert_eq!(next(&mut receiver), message("a", Some("have 3"), None));
    }

    #[test]
    fn update_can_withdraw_metadata() {
        let (sender, mut receiver) = channel(10, 10);
        set(&sender, "a", "have 1");
        set(&sender, "b", "have b");
        sender
            .update_metadata(bytes("a"), |pending| *pending = None)
            .unwrap();
        // Leaving nothing where nothing was sends nothing.
        sender.update_metadata(bytes("c"), |_| {}).unwrap();

        assert_eq!(sender.pending_metadata(), 1);
        assert_eq!(next(&mut receiver), message("b", Some("have b"), None));
        assert_eq!(next(&mut receiver), None);
    }

    #[test]
    fn oldest_metadata_is_dropped_beyond_the_limit() {
        let (sender, mut receiver) = channel(10, 2);
        set(&sender, "a", "have a");
        set(&sender, "b", "have b");
        // Replacing needs no room, and does not make `a` any younger.
        set(&sender, "a", "have a 2");
        assert_eq!(sender.pending_metadata(), 2);

        set(&sender, "c", "have c");
        assert_eq!(sender.pending_metadata(), 2);
        assert_eq!(next(&mut receiver), message("b", Some("have b"), None));
        assert_eq!(next(&mut receiver), message("c", Some("have c"), None));
        assert_eq!(next(&mut receiver), None);
    }

    #[test]
    fn metadata_does_not_need_room_in_the_queue() {
        let (sender, mut receiver) = channel(1, 10);
        sender.try_send(bytes("a"), bytes("1")).unwrap();
        assert!(matches!(
            sender.try_send(bytes("a"), bytes("2")),
            Err(TrySendError::Full(_))
        ));
        assert!(sender.is_full());

        set(&sender, "b", "have b");
        assert_eq!(next(&mut receiver), message("b", Some("have b"), None));
        assert_eq!(next(&mut receiver), message("a", None, Some("1")));
    }

    struct CountingWaker(AtomicUsize);

    impl Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn update_wakes_the_receiver() {
        let (sender, mut receiver) = channel(10, 10);
        let wakes = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);

        assert!(receiver.poll_next_unpin(&mut cx).is_pending());
        // An update that leaves nothing to send does not wake it.
        sender.update_metadata(bytes("a"), |_| {}).unwrap();
        assert_eq!(wakes.0.load(Ordering::SeqCst), 0);

        set(&sender, "a", "have 1");
        assert_eq!(wakes.0.load(Ordering::SeqCst), 1);
        assert_eq!(
            receiver.poll_next_unpin(&mut cx),
            Poll::Ready(message("a", Some("have 1"), None))
        );
    }

    #[test]
    fn dropping_the_senders_sends_what_is_left() {
        let (sender, mut receiver) = channel(10, 10);
        sender.try_send(bytes("a"), bytes("1")).unwrap();
        set(&sender, "b", "have b");
        drop(sender.clone());
        drop(sender);

        assert_eq!(
            receiver.next().now_or_never(),
            Some(message("b", Some("have b"), None))
        );
        assert_eq!(
            receiver.next().now_or_never(),
            Some(message("a", None, Some("1")))
        );
        // The end, rather than nothing to send right now.
        assert_eq!(receiver.next().now_or_never(), Some(None));
    }

    #[test]
    fn dropping_the_receiver_ends_the_subscription() {
        let (sender, receiver) = channel(10, 10);
        assert!(!sender.is_closed());
        drop(receiver);

        assert!(sender.is_closed());
        assert!(matches!(
            sender.try_send(bytes("a"), bytes("1")),
            Err(TrySendError::Closed(_))
        ));
        let mut called = false;
        assert_eq!(
            sender.update_metadata(bytes("a"), |_| called = true),
            Err(SubscriptionClosed)
        );
        assert!(!called);
    }

    #[test]
    fn a_panicking_update_changes_nothing() {
        let (sender, mut receiver) = channel(10, 10);
        set(&sender, "a", "have 1");

        let panicking = sender.clone();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = panicking.update_metadata(bytes("a"), |pending| {
                *pending = None;
                panic!("update failed");
            });
        }));
        assert!(result.is_err());

        // The sender still works, and the metadata is what it was.
        set(&sender, "b", "have b");
        assert_eq!(next(&mut receiver), message("a", Some("have 1"), None));
        assert_eq!(next(&mut receiver), message("b", Some("have b"), None));
    }
}
