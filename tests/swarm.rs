//! End-to-end tests through the public API: real swarms connected over the
//! memory transport, exchanging pieces on the channels handed to the
//! application.

use std::{collections::HashSet, num::NonZeroUsize, time::Duration};

use async_channel::{Receiver, Sender, TrySendError};
use futures::{AsyncReadExt, AsyncWriteExt, StreamExt};
use libp2p::{
    Multiaddr, PeerId, Stream, StreamProtocol, Swarm, SwarmBuilder,
    core::{Transport, transport::MemoryTransport, upgrade::Version},
    plaintext,
    swarm::{NetworkBehaviour, StreamErrorCode, StreamReset, SwarmEvent},
    yamux,
};
use waggle::{
    MAX_TOPIC_ID_LEN,
    behaviour::{Behaviour, Event},
    config::Config,
    error_code,
    handler::{CloseReason, ObjectPieces, PieceSender, TopicEvent, UnsubscribeReason},
};

const TOPIC: &[u8] = b"topic";
const TIMEOUT: Duration = Duration::from_secs(5);
const PROTOCOL: StreamProtocol = StreamProtocol::new("/waggle/1.0");

/// [`pieces`]`(1)` as on the wire: the length of the message, then the
/// object id, the metadata and the pieces as the fields 1, 2 and 3.
const PIECES_1_FRAME: [u8; 13] = [12, 0x0a, 1, 1, 0x12, 2, 1, 1, 0x1a, 3, 1, 1, 1];

/// Builds a swarm with `behaviour` on the memory transport, listening on the
/// returned address.
fn new_swarm<B: NetworkBehaviour>(behaviour: B) -> (Swarm<B>, Multiaddr) {
    let mut swarm = SwarmBuilder::with_new_identity()
        .with_tokio()
        .with_other_transport(|key| {
            MemoryTransport::default()
                .upgrade(Version::V1)
                .authenticate(plaintext::Config::new(key))
                .multiplex(yamux::Config::default())
        })
        .unwrap()
        .with_behaviour(|_| behaviour)
        .unwrap()
        .with_swarm_config(|config| config.with_idle_connection_timeout(Duration::from_secs(60)))
        .build();
    let addr: Multiaddr = format!("/memory/{}", rand::random::<u64>())
        .parse()
        .unwrap();
    swarm.listen_on(addr.clone()).unwrap();
    (swarm, addr)
}

/// Instructions for a node's swarm task.
enum Command {
    Dial(Multiaddr),
    /// Subscribes to [`TOPIC`], replying with the topic's receiver.
    Subscribe(Sender<Receiver<TopicEvent>>),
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
    topic: Option<Receiver<TopicEvent>>,
}

impl Node {
    fn spawn(config: Config) -> Self {
        let (mut swarm, addr) = new_swarm(Behaviour::new(config));
        let peer_id = *swarm.local_peer_id();
        let topic = swarm.behaviour_mut().subscribe(TOPIC.to_vec()).ok();

        let (commands, command_rx) = async_channel::unbounded();
        let (event_tx, events) = async_channel::unbounded();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    command = command_rx.recv() => match command {
                        Ok(Command::Dial(addr)) => swarm.dial(addr).unwrap(),
                        Ok(Command::Subscribe(reply)) => {
                            let topic = swarm.behaviour_mut().subscribe(TOPIC.to_vec());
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
    fn topic(&self) -> &Receiver<TopicEvent> {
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
    async fn next_topic_event(&self) -> TopicEvent {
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

    /// Waits for the end of `peer`'s subscription to [`TOPIC`], and returns
    /// why it ended.
    async fn unsubscribed(&self, peer: PeerId) -> UnsubscribeReason {
        match self.next().await {
            Event::Unsubscribed {
                peer_id,
                topic_id,
                reason,
                ..
            } => {
                assert_eq!(peer_id, peer);
                assert_eq!(topic_id, TOPIC);
                reason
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
    async fn recv(&self, peer: PeerId) -> ObjectPieces {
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

    /// Waits for our subscription stream to `peer` to close, and returns why
    /// it closed.
    async fn closed(&self, peer: PeerId) -> CloseReason {
        match self.next_topic_event().await {
            TopicEvent::Closed {
                peer_id, reason, ..
            } => {
                assert_eq!(peer_id, peer);
                reason
            }
            event => panic!("unexpected topic event {event:?}"),
        }
    }
}

/// A peer that does not run waggle: the test reads and writes its streams
/// itself, to check what waggle puts on the wire.
struct RawNode {
    peer_id: PeerId,
    addr: Multiaddr,
    control: libp2p_stream::Control,
    /// The peers the node connected to.
    connected: Receiver<PeerId>,
}

impl RawNode {
    fn spawn() -> Self {
        let (mut swarm, addr) = new_swarm(libp2p_stream::Behaviour::new());
        let peer_id = *swarm.local_peer_id();
        let control = swarm.behaviour().new_control();

        let (connected_tx, connected) = async_channel::unbounded();
        tokio::spawn(async move {
            loop {
                if let SwarmEvent::ConnectionEstablished { peer_id, .. } =
                    swarm.select_next_some().await
                {
                    let _ = connected_tx.try_send(peer_id);
                }
            }
        });

        Self {
            peer_id,
            addr,
            control,
            connected,
        }
    }

    /// Has `node` connect to this node.
    async fn connect(&self, node: &Node) {
        node.command(Command::Dial(self.addr.clone()));
        let peer_id = tokio::time::timeout(TIMEOUT, self.connected.recv())
            .await
            .expect("timed out waiting for a connection")
            .expect("node stopped");
        assert_eq!(peer_id, node.peer_id);
    }

    /// Opens a waggle stream to `node`, subscribing to `topic` on it.
    async fn subscribe(&mut self, node: &Node, topic: &[u8]) -> Stream {
        let mut stream = self
            .control
            .open_stream(node.peer_id, PROTOCOL)
            .await
            .unwrap();
        stream.write_all(&subscription_frame(topic)).await.unwrap();
        stream.flush().await.unwrap();
        stream
    }
}

/// A [`varint`](https://protobuf.dev/programming-guides/encoding/#varints).
fn varint(mut value: usize) -> Vec<u8> {
    let mut bytes = Vec::new();
    while value >= 0x80 {
        bytes.push(value as u8 | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
    bytes
}

/// The subscription to `topic` as on the wire: the length of the message,
/// then the topic id as the field 1.
fn subscription_frame(topic: &[u8]) -> Vec<u8> {
    let mut message = vec![0x0a];
    message.extend(varint(topic.len()));
    message.extend(topic);
    let mut frame = varint(message.len());
    frame.extend(message);
    frame
}

/// Reads exactly `len` bytes from `stream`.
async fn read(stream: &mut Stream, len: usize) -> Vec<u8> {
    let mut bytes = vec![0; len];
    tokio::time::timeout(TIMEOUT, stream.read_exact(&mut bytes))
        .await
        .expect("timed out reading from the stream")
        .expect("failed to read from the stream");
    bytes
}

/// Waits for the remote to reset `stream`, and returns the error code it
/// reset it with.
async fn reset_code(stream: &mut Stream) -> StreamErrorCode {
    let error = tokio::time::timeout(TIMEOUT, stream.read(&mut [0]))
        .await
        .expect("timed out waiting for a reset")
        .expect_err("the stream was not reset");
    StreamReset::from_error(&error)
        .unwrap_or_else(|| panic!("the stream failed without a reset: {error}"))
        .code()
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
        object_id: Some(vec![i].into()),
        metadata: Some(vec![i, i].into()),
        pieces: Some(vec![i; 3].into()),
    }
}

/// Pieces with a 32 KiB payload, so a few of them fill the transport's
/// buffers.
fn large_pieces(i: u32) -> ObjectPieces {
    ObjectPieces {
        object_id: Some(i.to_be_bytes().to_vec().into()),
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
    assert_eq!(b.recv(a.peer_id).await, pieces(1));
    b_a.try_send(pieces(2)).unwrap();
    assert_eq!(a.recv(b.peer_id).await, pieces(2));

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
    assert_eq!(a.recv(b.peer_id).await, pieces(1));
    c_a.try_send(pieces(2)).unwrap();
    assert_eq!(a.recv(c.peer_id).await, pieces(2));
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
        assert_eq!(b.recv(a.peer_id).await, large_pieces(i));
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
        assert_eq!(b.recv(a.peer_id).await, pieces(i));
    }

    // The writer made room as it drained the queue.
    a_b.try_send(pieces(4)).unwrap();
    assert_eq!(b.recv(a.peer_id).await, pieces(4));
}

#[tokio::test]
async fn dropping_receiver_unsubscribes() {
    let a = Node::spawn(Config::default());
    let mut b = Node::spawn(Config::default());
    let (a_b, b_a) = connect(&a, &b).await;

    b.unsubscribe();
    assert_eq!(
        a.unsubscribed(b.peer_id).await,
        UnsubscribeReason::Unsubscribed
    );
    assert!(matches!(
        a_b.try_send(pieces(0)),
        Err(TrySendError::Closed(_))
    ));

    // A's subscription to B is untouched.
    b_a.try_send(pieces(1)).unwrap();
    assert_eq!(a.recv(b.peer_id).await, pieces(1));
}

#[tokio::test]
async fn subscribing_again_after_dropping_receiver() {
    let a = Node::spawn(Config::default());
    let mut b = Node::spawn(Config::default());
    let (_a_b, _b_a) = connect(&a, &b).await;

    b.unsubscribe();
    assert_eq!(
        a.unsubscribed(b.peer_id).await,
        UnsubscribeReason::Unsubscribed
    );

    // The subscription opens again on the existing connection.
    b.subscribe().await;
    let a_b = a.subscribed(b.peer_id).await;
    b.opened(a.peer_id).await;
    a_b.try_send(pieces(0)).unwrap();
    assert_eq!(b.recv(a.peer_id).await, pieces(0));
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
    assert_eq!(
        a.unsubscribed(b.peer_id).await,
        UnsubscribeReason::SenderDropped
    );
    assert_eq!(b.recv(a.peer_id).await, pieces(0));
    assert_eq!(b.closed(a.peer_id).await, CloseReason::NotInterested);
}

#[tokio::test]
async fn connection_close_ends_everything() {
    let a = Node::spawn(Config::default());
    let b = Node::spawn(Config::default());
    let (a_b, b_a) = connect(&a, &b).await;

    a.command(Command::Disconnect(b.peer_id));
    assert_eq!(
        a.unsubscribed(b.peer_id).await,
        UnsubscribeReason::ConnectionClosed
    );
    b.unsubscribed(a.peer_id).await;
    assert_eq!(a.closed(b.peer_id).await, CloseReason::ConnectionClosed);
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

    assert_eq!(b.recv(a.peer_id).await, pieces(0));
    assert_eq!(b.recv(a.peer_id).await, pieces(1));
    b.closed(a.peer_id).await;
}

#[tokio::test]
async fn pieces_without_fields() {
    let a = Node::spawn(Config::default());
    let b = Node::spawn(Config::default());
    let (a_b, _b_a) = connect(&a, &b).await;

    let empty = ObjectPieces {
        object_id: None,
        metadata: None,
        pieces: None,
    };
    a_b.try_send(empty.clone()).unwrap();
    assert_eq!(b.recv(a.peer_id).await, empty);
}

#[tokio::test]
async fn non_whitelisted_subscription_is_reset_as_not_interested() {
    let whitelist = HashSet::from([b"other".to_vec()]);
    let a = Node::spawn(Config::default().set_topic_whitelist(Some(whitelist)));
    let b = Node::spawn(Config::default());

    // A's subscription to B opens. B's subscription to A is reset: A will
    // never send on the topic.
    a.command(Command::Dial(b.addr.clone()));
    let _b_a = b.subscribed(a.peer_id).await;
    a.opened(b.peer_id).await;
    b.opened(a.peer_id).await;
    assert_eq!(b.closed(a.peer_id).await, CloseReason::NotInterested);
    a.no_event().await;
}

#[tokio::test]
async fn subscription_over_the_limit_is_reset() {
    let a = Node::spawn(Config::default().set_max_topic_subscription(0));
    let b = Node::spawn(Config::default());

    a.command(Command::Dial(b.addr.clone()));
    let _b_a = b.subscribed(a.peer_id).await;
    a.opened(b.peer_id).await;
    b.opened(a.peer_id).await;
    assert_eq!(
        b.closed(a.peer_id).await,
        CloseReason::Reset(StreamErrorCode::RESOURCE_LIMIT_EXCEEDED)
    );
    a.no_event().await;
}

#[tokio::test]
async fn too_large_message_is_a_protocol_violation() {
    let a = Node::spawn(Config::default());
    let b = Node::spawn(Config::default().set_max_protobuf_size(1024));
    let (a_b, _b_a) = connect(&a, &b).await;

    a_b.try_send(large_pieces(0)).unwrap();
    assert_eq!(b.closed(a.peer_id).await, CloseReason::InvalidMessage);
    assert_eq!(
        a.unsubscribed(b.peer_id).await,
        UnsubscribeReason::Reset(StreamErrorCode::PROTOCOL_VIOLATION)
    );
}

#[tokio::test]
async fn subscription_and_pieces_on_the_wire() {
    let mut a = Node::spawn(Config::default());
    let mut raw = RawNode::spawn();
    let mut incoming = raw.control.accept(PROTOCOL).unwrap();
    raw.connect(&a).await;

    // A subscribes to the topic on a stream it opens.
    let (peer_id, mut stream) = tokio::time::timeout(TIMEOUT, incoming.next())
        .await
        .expect("timed out waiting for a stream")
        .unwrap();
    assert_eq!(peer_id, a.peer_id);
    let subscription = [&[7, 0x0a, 5][..], TOPIC].concat();
    assert_eq!(read(&mut stream, subscription.len()).await, subscription);
    a.opened(raw.peer_id).await;

    // A reads the pieces we send on the stream.
    stream.write_all(&PIECES_1_FRAME).await.unwrap();
    assert_eq!(a.recv(raw.peer_id).await, pieces(1));

    // A unsubscribes by resetting the stream.
    a.unsubscribe();
    assert_eq!(reset_code(&mut stream).await, error_code::UNSUBSCRIBE);
}

#[tokio::test]
async fn reset_by_the_peer_closes_our_subscription() {
    let a = Node::spawn(Config::default());
    let mut raw = RawNode::spawn();
    let mut incoming = raw.control.accept(PROTOCOL).unwrap();
    raw.connect(&a).await;

    let (_, stream) = tokio::time::timeout(TIMEOUT, incoming.next())
        .await
        .expect("timed out waiting for a stream")
        .unwrap();
    a.opened(raw.peer_id).await;

    // Any error code closes the subscription, not only the ones of waggle.
    let code = StreamErrorCode::new(42);
    stream.reset(code);
    assert_eq!(a.closed(raw.peer_id).await, CloseReason::Reset(code));
}

#[tokio::test]
async fn newest_stream_replaces_the_subscription() {
    let a = Node::spawn(Config::default());
    let mut raw = RawNode::spawn();
    raw.connect(&a).await;

    let mut first = raw.subscribe(&a, TOPIC).await;
    let to_first = a.subscribed(raw.peer_id).await;

    // A second stream for the topic takes over the subscription, and the
    // first one is reset.
    let mut second = raw.subscribe(&a, TOPIC).await;
    assert_eq!(
        a.unsubscribed(raw.peer_id).await,
        UnsubscribeReason::Replaced
    );
    let to_second = a.subscribed(raw.peer_id).await;
    assert_eq!(reset_code(&mut first).await, StreamErrorCode::NO_ERROR);
    assert!(matches!(
        to_first.try_send(pieces(0)),
        Err(TrySendError::Closed(_))
    ));

    to_second.try_send(pieces(1)).unwrap();
    assert_eq!(
        read(&mut second, PIECES_1_FRAME.len()).await,
        PIECES_1_FRAME
    );

    // The end of the first stream does not end the subscription.
    a.no_event().await;
    second.reset(error_code::UNSUBSCRIBE);
    assert_eq!(
        a.unsubscribed(raw.peer_id).await,
        UnsubscribeReason::Unsubscribed
    );
}

#[tokio::test]
async fn topic_id_length_limit() {
    let a = Node::spawn(Config::default());
    let mut raw = RawNode::spawn();
    raw.connect(&a).await;

    let mut stream = raw.subscribe(&a, &[0; MAX_TOPIC_ID_LEN + 1]).await;
    assert_eq!(
        reset_code(&mut stream).await,
        StreamErrorCode::PROTOCOL_VIOLATION
    );
    a.no_event().await;

    let _stream = raw.subscribe(&a, &[0; MAX_TOPIC_ID_LEN]).await;
    match a.next().await {
        Event::Subscribed { topic_id, .. } => assert_eq!(topic_id, [0; MAX_TOPIC_ID_LEN]),
        event => panic!("unexpected event {event:?}"),
    }
}

#[tokio::test]
async fn closing_the_write_half_does_not_unsubscribe() {
    let a = Node::spawn(Config::default());
    let mut raw = RawNode::spawn();
    raw.connect(&a).await;

    // The subscriber sends nothing after subscribing, so it may as well
    // close its half of the stream.
    let mut stream = raw.subscribe(&a, TOPIC).await;
    stream.close().await.unwrap();
    let sender = a.subscribed(raw.peer_id).await;
    a.no_event().await;

    sender.try_send(pieces(1)).unwrap();
    assert_eq!(
        read(&mut stream, PIECES_1_FRAME.len()).await,
        PIECES_1_FRAME
    );

    // With nothing left to read, A learns about the reset when it writes.
    stream.reset(error_code::UNSUBSCRIBE);
    let unsubscribed = tokio::time::timeout(TIMEOUT, async {
        loop {
            let _ = sender.try_send(pieces(1));
            if let Ok(event) =
                tokio::time::timeout(Duration::from_millis(10), a.events.recv()).await
            {
                return event.unwrap();
            }
        }
    })
    .await
    .expect("timed out waiting for the subscription to end");
    assert!(matches!(
        unsubscribed,
        Event::Unsubscribed {
            reason: UnsubscribeReason::Unsubscribed,
            ..
        }
    ));
}
