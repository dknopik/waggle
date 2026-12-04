//! End-to-end tests through the public API: real swarms connected over the
//! memory transport, exchanging pieces on the channels handed to the
//! application.

use std::{array::TryFromSliceError, convert::Infallible, num::NonZeroUsize, time::Duration};

use async_channel::{Receiver, Sender, TrySendError};
use bytes::Bytes;
use futures::StreamExt;
use libp2p::{
    Multiaddr, PeerId, Swarm, SwarmBuilder,
    core::{Transport, transport::MemoryTransport, upgrade::Version},
    plaintext,
    swarm::SwarmEvent,
    yamux,
};
use waggle::{
    behaviour::{Behaviour, Event},
    config::Config,
    decoder::{DecodedPieces, Decoder},
    handler::{ObjectPieces, PieceSender, TopicEvent},
};

const TOPIC: &[u8] = b"topic";
const TIMEOUT: Duration = Duration::from_secs(5);
/// The limit the nodes subscribe to [`TOPIC`] with, unless the test sets
/// another.
const MAX_PROTOBUF_SIZE: usize = 64 * 1024;

/// Leaves a field as its bytes. Decodes the object ids and the pieces.
struct Raw;

impl Decoder for Raw {
    type Output = Bytes;
    type Error = Infallible;

    fn decode(&self, bytes: Bytes) -> Result<Bytes, Infallible> {
        Ok(bytes)
    }
}

/// Decodes a big-endian `u16`, of exactly two bytes. Decodes the metadata.
struct BigEndian;

impl Decoder for BigEndian {
    type Output = u16;
    type Error = TryFromSliceError;

    fn decode(&self, bytes: Bytes) -> Result<u16, TryFromSliceError> {
        bytes.as_ref().try_into().map(u16::from_be_bytes)
    }
}

/// The pieces the nodes receive on [`TOPIC`].
type Decoded = DecodedPieces<Bytes, u16, Bytes>;
/// The events on the channel of [`TOPIC`].
type Topic = TopicEvent<Bytes, u16, Bytes>;

/// Subscribes to [`TOPIC`], limiting its messages to `max_protobuf_size`.
fn subscribe(behaviour: &mut Behaviour, max_protobuf_size: usize) -> Option<Receiver<Topic>> {
    behaviour.subscribe(TOPIC.to_vec(), Raw, BigEndian, Raw, max_protobuf_size)
}

/// Instructions for a node's swarm task.
enum Command {
    Dial(Multiaddr),
    /// Subscribes to [`TOPIC`], replying with the topic's receiver.
    Subscribe(Sender<Receiver<Topic>>),
    Disconnect(PeerId),
}

/// A swarm subscribed to [`TOPIC`] and listening on a memory address, driven
/// by its own task. The test talks to it through channels.
struct Node {
    peer_id: PeerId,
    addr: Multiaddr,
    commands: Sender<Command>,
    events: Receiver<Event>,
    /// The receiver of [`TOPIC`]'s events, until the test unsubscribes.
    topic: Option<Receiver<Topic>>,
}

impl Node {
    fn spawn(config: Config) -> Self {
        Self::spawn_with_limit(config, MAX_PROTOBUF_SIZE)
    }

    /// Spawns a node that limits the messages it receives on [`TOPIC`] to
    /// `max_protobuf_size`.
    fn spawn_with_limit(config: Config, max_protobuf_size: usize) -> Self {
        let mut swarm: Swarm<Behaviour> = SwarmBuilder::with_new_identity()
            .with_tokio()
            .with_other_transport(|key| {
                MemoryTransport::default()
                    .upgrade(Version::V1)
                    .authenticate(plaintext::Config::new(key))
                    .multiplex(yamux::Config::default())
            })
            .unwrap()
            .with_behaviour(|_| Behaviour::new(config))
            .unwrap()
            .with_swarm_config(|config| {
                config.with_idle_connection_timeout(Duration::from_secs(60))
            })
            .build();
        let peer_id = *swarm.local_peer_id();
        let addr: Multiaddr = format!("/memory/{}", rand::random::<u64>())
            .parse()
            .unwrap();
        swarm.listen_on(addr.clone()).unwrap();
        let topic = subscribe(swarm.behaviour_mut(), max_protobuf_size);

        let (commands, command_rx) = async_channel::unbounded();
        let (event_tx, events) = async_channel::unbounded();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    command = command_rx.recv() => match command {
                        Ok(Command::Dial(addr)) => swarm.dial(addr).unwrap(),
                        Ok(Command::Subscribe(reply)) => {
                            let topic = subscribe(swarm.behaviour_mut(), max_protobuf_size);
                            let _ = reply.try_send(topic.expect("already subscribed"));
                        }
                        Ok(Command::Disconnect(peer_id)) => {
                            let _ = swarm.disconnect_peer_id(peer_id);
                        }
                        Err(_) => return,
                    },
                    event = swarm.select_next_some() => {
                        if let SwarmEvent::Behaviour(event) = event {
                            let _ = event_tx.try_send(event);
                        }
                    }
                }
            }
        });

        Self {
            peer_id,
            addr,
            commands,
            events,
            topic,
        }
    }

    fn command(&self, command: Command) {
        self.commands.try_send(command).unwrap();
    }

    /// Unsubscribes from [`TOPIC`] by dropping its receiver.
    fn unsubscribe(&mut self) {
        self.topic = None;
    }

    /// Subscribes to [`TOPIC`] again.
    async fn subscribe(&mut self) {
        let (reply, topic) = async_channel::bounded(1);
        self.command(Command::Subscribe(reply));
        self.topic = Some(topic.recv().await.expect("node stopped"));
    }

    /// The receiver of [`TOPIC`]'s events.
    fn topic(&self) -> &Receiver<Topic> {
        self.topic.as_ref().expect("not subscribed")
    }

    /// Waits for the next behaviour event.
    async fn next(&self) -> Event {
        tokio::time::timeout(TIMEOUT, self.events.recv())
            .await
            .expect("timed out waiting for an event")
            .expect("node stopped")
    }

    /// Waits for the next event on [`TOPIC`].
    async fn next_topic_event(&self) -> Topic {
        tokio::time::timeout(TIMEOUT, self.topic().recv())
            .await
            .expect("timed out waiting for a topic event")
            .expect("topic receiver closed")
    }

    /// Asserts that no behaviour or topic event arrives for a while.
    async fn no_event(&self) {
        if let Ok(event) =
            tokio::time::timeout(Duration::from_millis(300), self.events.recv()).await
        {
            panic!("unexpected event {event:?}");
        }
        if let Some(Ok(event)) = self.topic.as_ref().map(Receiver::try_recv) {
            panic!("unexpected topic event {event:?}");
        }
    }

    /// Waits for `peer`'s subscription to [`TOPIC`], and returns the sender to
    /// it.
    async fn subscribed(&self, peer: PeerId) -> PieceSender {
        match self.next().await {
            Event::Subscribed {
                peer_id,
                topic_id,
                sender,
                ..
            } => {
                assert_eq!(peer_id, peer);
                assert_eq!(topic_id, TOPIC);
                sender
            }
            event => panic!("unexpected event {event:?}"),
        }
    }

    /// Waits for the end of `peer`'s subscription to [`TOPIC`].
    async fn unsubscribed(&self, peer: PeerId) {
        match self.next().await {
            Event::Unsubscribed {
                peer_id, topic_id, ..
            } => {
                assert_eq!(peer_id, peer);
                assert_eq!(topic_id, TOPIC);
            }
            event => panic!("unexpected event {event:?}"),
        }
    }

    /// Waits for our subscription stream to `peer` to open.
    async fn opened(&self, peer: PeerId) {
        match self.next_topic_event().await {
            TopicEvent::Opened { peer_id, .. } => assert_eq!(peer_id, peer),
            event => panic!("unexpected topic event {event:?}"),
        }
    }

    /// Waits for the next pieces from `peer`.
    async fn recv(&self, peer: PeerId) -> Decoded {
        match self.next_topic_event().await {
            TopicEvent::Pieces {
                peer_id, pieces, ..
            } => {
                assert_eq!(peer_id, peer);
                pieces
            }
            event => panic!("unexpected topic event {event:?}"),
        }
    }

    /// Waits for our subscription stream to `peer` to close.
    async fn closed(&self, peer: PeerId) {
        match self.next_topic_event().await {
            TopicEvent::Closed { peer_id, .. } => assert_eq!(peer_id, peer),
            event => panic!("unexpected topic event {event:?}"),
        }
    }
}

/// Connects `a` to `b` and returns each side's sender to the other, once
/// both subscription streams are open.
async fn connect(a: &Node, b: &Node) -> (PieceSender, PieceSender) {
    a.command(Command::Dial(b.addr.clone()));
    let a_b = a.subscribed(b.peer_id).await;
    let b_a = b.subscribed(a.peer_id).await;
    a.opened(b.peer_id).await;
    b.opened(a.peer_id).await;
    (a_b, b_a)
}

fn pieces(i: u8) -> ObjectPieces {
    ObjectPieces {
        object_id: vec![i].into(),
        metadata: Some(vec![i, i].into()),
        pieces: Some(vec![i; 3].into()),
    }
}

/// What a node receives when sent `pieces(i)`.
fn decoded(i: u8) -> Decoded {
    DecodedPieces {
        object_id: vec![i].into(),
        metadata: Some(u16::from_be_bytes([i, i])),
        pieces: Some(vec![i; 3].into()),
    }
}

/// Pieces with a 32 KiB payload, so a few of them fill the transport's
/// buffers.
fn large_pieces(i: u32) -> ObjectPieces {
    ObjectPieces {
        object_id: i.to_be_bytes().to_vec().into(),
        metadata: None,
        pieces: Some(vec![0; 32 * 1024].into()),
    }
}

/// What a node receives when sent `large_pieces(i)`.
fn large_decoded(i: u32) -> Decoded {
    DecodedPieces {
        object_id: i.to_be_bytes().to_vec().into(),
        metadata: None,
        pieces: Some(vec![0; 32 * 1024].into()),
    }
}

#[tokio::test]
async fn pieces_flow_both_ways() {
    let a = Node::spawn(Config::default());
    let b = Node::spawn(Config::default());
    let (a_b, b_a) = connect(&a, &b).await;

    a_b.try_send(pieces(1)).unwrap();
    assert_eq!(b.recv(a.peer_id).await, decoded(1));
    b_a.try_send(pieces(2)).unwrap();
    assert_eq!(a.recv(b.peer_id).await, decoded(2));

    a.no_event().await;
    b.no_event().await;
}

#[tokio::test]
async fn pieces_from_all_peers_share_the_receiver() {
    let a = Node::spawn(Config::default());
    let b = Node::spawn(Config::default());
    let c = Node::spawn(Config::default());
    let (_a_b, b_a) = connect(&a, &b).await;
    let (_a_c, c_a) = connect(&a, &c).await;

    b_a.try_send(pieces(1)).unwrap();
    assert_eq!(a.recv(b.peer_id).await, decoded(1));
    c_a.try_send(pieces(2)).unwrap();
    assert_eq!(a.recv(c.peer_id).await, decoded(2));
}

#[tokio::test]
async fn full_receive_queue_pauses_reading() {
    let a = Node::spawn(Config::default().set_max_send_queue_limit(NonZeroUsize::new(10).unwrap()));
    let b = Node::spawn(Config::default().set_max_receive_queue_len(NonZeroUsize::new(2).unwrap()));
    let (a_b, _b_a) = connect(&a, &b).await;

    // B stops reading once its receive queue is full. The transport's
    // buffers fill next, then A's send queue, which stays full instead of
    // draining. A queue full for a short while only means A sent faster than
    // its writer drains.
    let mut sent = 0;
    let mut full_polls = 0;
    tokio::time::timeout(TIMEOUT, async {
        while full_polls < 30 {
            match a_b.try_send(large_pieces(sent)) {
                Ok(()) => {
                    sent += 1;
                    full_polls = 0;
                    tokio::task::yield_now().await;
                }
                Err(TrySendError::Full(_)) => {
                    full_polls += 1;
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Err(TrySendError::Closed(_)) => panic!("subscription closed"),
            }
        }
    })
    .await
    .expect("send queue did not stay full");
    assert!(b.topic().is_full());

    // Draining the queue resumes reading, without losing pieces.
    for i in 0..sent {
        assert_eq!(b.recv(a.peer_id).await, large_decoded(i));
    }
}

#[tokio::test]
async fn send_queue_limit() {
    let a = Node::spawn(Config::default().set_max_send_queue_limit(NonZeroUsize::new(3).unwrap()));
    let b = Node::spawn(Config::default());
    let (a_b, _b_a) = connect(&a, &b).await;

    // Nothing runs between these sends on the current-thread runtime.
    for i in 0..3 {
        a_b.try_send(pieces(i)).unwrap();
    }
    assert!(matches!(
        a_b.try_send(pieces(3)),
        Err(TrySendError::Full(_))
    ));
    for i in 0..3 {
        assert_eq!(b.recv(a.peer_id).await, decoded(i));
    }

    // The writer made room as it drained the queue.
    a_b.try_send(pieces(4)).unwrap();
    assert_eq!(b.recv(a.peer_id).await, decoded(4));
}

#[tokio::test]
async fn dropping_receiver_unsubscribes() {
    let a = Node::spawn(Config::default());
    let mut b = Node::spawn(Config::default());
    let (a_b, b_a) = connect(&a, &b).await;

    b.unsubscribe();
    a.unsubscribed(b.peer_id).await;
    assert!(matches!(
        a_b.try_send(pieces(0)),
        Err(TrySendError::Closed(_))
    ));

    // A's subscription to B is untouched.
    b_a.try_send(pieces(1)).unwrap();
    assert_eq!(a.recv(b.peer_id).await, decoded(1));
}

#[tokio::test]
async fn subscribing_again_after_dropping_receiver() {
    let a = Node::spawn(Config::default());
    let mut b = Node::spawn(Config::default());
    let (_a_b, _b_a) = connect(&a, &b).await;

    b.unsubscribe();
    a.unsubscribed(b.peer_id).await;

    // The subscription opens again on the existing connection.
    b.subscribe().await;
    let a_b = a.subscribed(b.peer_id).await;
    b.opened(a.peer_id).await;
    a_b.try_send(pieces(0)).unwrap();
    assert_eq!(b.recv(a.peer_id).await, decoded(0));
}

#[tokio::test]
async fn dropping_sender_ends_subscription() {
    let a = Node::spawn(Config::default());
    let b = Node::spawn(Config::default().set_max_receive_queue_len(NonZeroUsize::new(1).unwrap()));
    let (a_b, _b_a) = connect(&a, &b).await;

    // The piece fills B's receive queue, so the end of the stream waits for
    // room behind it.
    a_b.try_send(pieces(0)).unwrap();
    drop(a_b);
    a.unsubscribed(b.peer_id).await;
    assert_eq!(b.recv(a.peer_id).await, decoded(0));
    b.closed(a.peer_id).await;
}

#[tokio::test]
async fn connection_close_ends_everything() {
    let a = Node::spawn(Config::default());
    let b = Node::spawn(Config::default());
    let (a_b, b_a) = connect(&a, &b).await;

    a.command(Command::Disconnect(b.peer_id));
    a.unsubscribed(b.peer_id).await;
    b.unsubscribed(a.peer_id).await;
    a.closed(b.peer_id).await;
    b.closed(a.peer_id).await;
    a.no_event().await;
    b.no_event().await;

    assert!(matches!(
        a_b.try_send(pieces(0)),
        Err(TrySendError::Closed(_))
    ));
    assert!(matches!(
        b_a.try_send(pieces(0)),
        Err(TrySendError::Closed(_))
    ));
}

#[tokio::test]
async fn connection_close_delivers_waiting_pieces() {
    let a = Node::spawn(Config::default());
    let b = Node::spawn(Config::default().set_max_receive_queue_len(NonZeroUsize::new(1).unwrap()));
    let (a_b, _b_a) = connect(&a, &b).await;

    // The first piece fills B's receive queue, the second waits for room.
    a_b.try_send(pieces(0)).unwrap();
    a_b.try_send(pieces(1)).unwrap();
    tokio::time::timeout(TIMEOUT, async {
        while !b.topic().is_full() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("receive queue did not fill");
    tokio::time::sleep(Duration::from_millis(100)).await;

    // The full receive queue does not hold up closing the connection: A sees
    // it close before B drains the queue.
    b.command(Command::Disconnect(a.peer_id));
    b.unsubscribed(a.peer_id).await;
    a.unsubscribed(b.peer_id).await;
    a.closed(b.peer_id).await;

    assert_eq!(b.recv(a.peer_id).await, decoded(0));
    assert_eq!(b.recv(a.peer_id).await, decoded(1));
    b.closed(a.peer_id).await;
}

#[tokio::test]
async fn invalid_field_ends_subscription_stream() {
    let a = Node::spawn(Config::default());
    let b = Node::spawn(Config::default());
    let (a_b, b_a) = connect(&a, &b).await;

    // The metadata is not the two bytes of a `u16`: B does not deliver the
    // pieces, and closes the stream they arrived on.
    a_b.try_send(ObjectPieces {
        metadata: Some(vec![0; 3].into()),
        ..pieces(0)
    })
    .unwrap();
    b.closed(a.peer_id).await;
    a.unsubscribed(b.peer_id).await;

    // A's subscription to B is untouched.
    b_a.try_send(pieces(1)).unwrap();
    assert_eq!(a.recv(b.peer_id).await, decoded(1));
    b.no_event().await;
}

#[tokio::test]
async fn subscription_limits_protobuf_size() {
    let a = Node::spawn(Config::default());
    let b = Node::spawn_with_limit(Config::default(), 1024);
    let (a_b, b_a) = connect(&a, &b).await;

    // Within B's limit.
    a_b.try_send(pieces(0)).unwrap();
    assert_eq!(b.recv(a.peer_id).await, decoded(0));

    // A subscribed with a larger limit, which B's does not lower.
    b_a.try_send(large_pieces(1)).unwrap();
    assert_eq!(a.recv(b.peer_id).await, large_decoded(1));

    // Over B's limit: B closes the stream.
    a_b.try_send(large_pieces(2)).unwrap();
    b.closed(a.peer_id).await;
    a.unsubscribed(b.peer_id).await;
    b.no_event().await;
}
