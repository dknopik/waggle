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

/// Include protobuf generated wire-format types.
pub(crate) mod proto {
    #![allow(unreachable_pub, dead_code)]
    include!("waggle.pb.rs");
}

use std::iter;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use asynchronous_codec::{Decoder, Encoder, Framed};
use bytes::BytesMut;
use futures::future::BoxFuture;
use futures::{FutureExt, SinkExt, StreamExt};
use libp2p::StreamProtocol;
use libp2p::core::{
    protocol_io::{
        Direction, FrameCapture, FrameOwner, ObjectFrame, Observer, PartitionFrame, PartitionLabel,
        ProtocolStream, ReceiveCapture,
    },
    upgrade::{InboundUpgrade, OutboundUpgrade, UpgradeInfo},
};
use libp2p::futures::{AsyncRead, AsyncWrite};
use prost_codec::WireField;

use crate::protocol::proto::TopicSubscription;

const WAGGLE_PROTOCL: &str = "/waggle/1.0";

pub type PieceStream<C> = Framed<ProtocolStream<C>, PieceCodec>;

/// Protocol upgrade. On negotiation, creates a framed
/// substream for encoding and decoding protobuf messages.
#[derive(Debug, Clone)]
pub struct InboundProtocol {
    max_protobuf_size: usize,
    max_open_streams: usize,
    current_open_streams: Arc<AtomicUsize>,
    io_observer: Option<Observer>,
}

impl InboundProtocol {
    pub(crate) fn new(
        max_protobuf_size: usize,
        max_open_streams: usize,
        io_observer: Option<Observer>,
    ) -> Self {
        Self {
            max_protobuf_size,
            max_open_streams,
            current_open_streams: Arc::new(AtomicUsize::new(0)),
            io_observer,
        }
    }

    pub(crate) fn stream_closed(&mut self) {
        self.current_open_streams.fetch_sub(1, Ordering::SeqCst);
    }
}

impl UpgradeInfo for InboundProtocol {
    type Info = StreamProtocol;
    type InfoIter = iter::Once<StreamProtocol>;

    fn protocol_info(&self) -> Self::InfoIter {
        iter::once(StreamProtocol::new(WAGGLE_PROTOCL))
    }
}

impl<C> InboundUpgrade<C> for InboundProtocol
where
    C: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Output = (TopicSubscription, PieceStream<C>);
    type Error = Error;
    type Future = BoxFuture<'static, Result<Self::Output, Self::Error>>;

    fn upgrade_inbound(self, stream: C, _: Self::Info) -> Self::Future {
        let current_open_streams = self.current_open_streams.clone();
        let max_open_streams = self.max_open_streams;
        async move {
            let capture_objects = self.io_observer.is_some();
            let stream = ProtocolStream::new(stream, self.io_observer.clone());
            let mut codec = SubscriptionCodec::new(self.max_protobuf_size);
            codec.partition = PartitionCodec::new(self.io_observer, stream.receive_capture());
            let mut framed = Framed::new(stream, codec);
            let subscription = framed.next().await.ok_or(Error::ClosedStream)??;
            let parts = framed
                .into_parts()
                .map_codec(|codec| codec.pieces(&subscription.topic_id, false));
            let mut framed = Framed::from_parts(parts);
            if capture_objects {
                framed.codec_mut().capture = Some(Box::default());
            }
            current_open_streams
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |cur| {
                    (cur < max_open_streams).then_some(cur + 1)
                })
                .map_err(|_| Error::MaxStreamsReached)?;
            Ok((subscription, framed))
        }
        .boxed()
    }
}

#[derive(Debug)]
pub struct OutboundProtocol {
    pub(crate) max_protobuf_size: usize,
    pub(crate) topic_id: Vec<u8>,
    pub(crate) io_observer: Option<Observer>,
}

impl UpgradeInfo for OutboundProtocol {
    type Info = StreamProtocol;
    type InfoIter = iter::Once<StreamProtocol>;

    fn protocol_info(&self) -> Self::InfoIter {
        iter::once(StreamProtocol::new(WAGGLE_PROTOCL))
    }
}

impl<C> OutboundUpgrade<C> for OutboundProtocol
where
    C: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Output = (Vec<u8>, PieceStream<C>);
    type Error = prost_codec::Error;
    type Future = BoxFuture<'static, Result<Self::Output, Self::Error>>;

    fn upgrade_outbound(self, stream: C, _: Self::Info) -> Self::Future {
        async move {
            let subscription = proto::TopicSubscription {
                topic_id: self.topic_id.clone(),
            };
            let stream = ProtocolStream::new(stream, self.io_observer.clone());
            let mut codec = SubscriptionCodec::new(self.max_protobuf_size);
            codec.partition = PartitionCodec::new(self.io_observer, stream.receive_capture());
            let mut framed = Framed::new(stream, codec);
            if framed.codec().partition.as_ref().is_some_and(|p| p.write) {
                framed.feed(subscription).await?;
                let partition = framed
                    .codec_mut()
                    .partition
                    .as_mut()
                    .map(|p| std::mem::take(&mut p.scratch));
                framed.arm_partition(partition);
                framed.flush().await?;
            } else {
                framed.send(subscription).await?;
            }

            let parts = framed
                .into_parts()
                .map_codec(|codec| codec.pieces(&self.topic_id, true));
            let framed = Framed::from_parts(parts);
            Ok((self.topic_id, framed))
        }
        .boxed()
    }
}

/// Codec for the initial [`proto::TopicSubscription`] message on a waggle substream.
#[derive(Debug)]
pub struct SubscriptionCodec {
    inner: prost_codec::Codec<proto::TopicSubscription>,
    max_protobuf_size: usize,
    partition: Option<Box<PartitionCodec>>,
}

impl SubscriptionCodec {
    /// Creates a new `SubscriptionCodec` with the given maximum protobuf message size.
    pub fn new(max_protobuf_size: usize) -> Self {
        Self {
            inner: prost_codec::Codec::new(max_protobuf_size),
            max_protobuf_size,
            partition: None,
        }
    }

    fn pieces(self, topic: &[u8], can_receive: bool) -> PieceCodec {
        let mut codec = PieceCodec::from(self);
        if let Some(partition) = &mut codec.partition {
            partition.kind = FrameKind::Pieces {
                label: partition.topic_label(topic),
                can_receive,
            };
        }
        codec
    }
}

impl Encoder for SubscriptionCodec {
    type Item<'a> = proto::TopicSubscription;
    type Error = prost_codec::Error;
    fn encode(&mut self, item: Self::Item<'_>, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let start = dst.len();
        self.inner.encode(item, dst)?;
        if let Some(partition) = &mut self.partition
            && partition.write
            && let Some(frame) = dst.get(start..)
        {
            partition.encoded(frame);
        }
        Ok(())
    }
}
impl Decoder for SubscriptionCodec {
    type Item = proto::TopicSubscription;
    type Error = prost_codec::Error;
    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        decode_partition(&mut self.inner, &mut self.partition, src)
    }
}

/// Codec for [`proto::ObjectPieces`] messages on an established waggle substream.
#[derive(Debug)]
pub struct PieceCodec {
    inner: prost_codec::Codec<proto::ObjectPieces>,
    capture: Option<Box<FrameCapture>>,
    partition: Option<Box<PartitionCodec>>,
}

impl From<SubscriptionCodec> for PieceCodec {
    fn from(sub: SubscriptionCodec) -> Self {
        Self {
            inner: prost_codec::Codec::new(sub.max_protobuf_size),
            capture: None,
            partition: sub.partition,
        }
    }
}

impl PieceCodec {
    pub(crate) fn prepare_frame(
        &mut self,
        owner: Option<FrameOwner>,
        scratch: Option<PartitionFrame>,
    ) {
        if let Some(capture) = &mut self.capture {
            capture.prepare(owner);
        }
        if let Some(partition) = &mut self.partition
            && let Some(scratch) = scratch
        {
            partition.scratch = scratch;
        }
    }

    pub(crate) fn take_partition(&mut self) -> Option<PartitionFrame> {
        self.partition
            .as_mut()
            .filter(|p| p.write)
            .map(|p| std::mem::take(&mut p.scratch))
    }

    pub(crate) fn take_frame(&mut self) -> Option<ObjectFrame> {
        self.capture.as_mut()?.take_frame()
    }
}

impl Encoder for PieceCodec {
    type Item<'a> = proto::ObjectPieces;
    type Error = prost_codec::Error;
    fn encode(&mut self, item: Self::Item<'_>, dst: &mut BytesMut) -> Result<(), Self::Error> {
        let start = dst.len();
        self.inner.encode(item, dst)?;
        if let Some(partition) = &mut self.partition
            && partition.write
            && let Some(frame) = dst.get(start..)
        {
            partition.encoded(frame);
        }
        if let Some(capture) = &mut self.capture
            && let Some(frame) = dst.get(start..)
        {
            capture.encoded(frame, |frame| {
                prost_codec::object_value_ranges(frame, None, &[2, 3, 4], 4, [2, 3])
            });
        }
        Ok(())
    }
}

impl Decoder for PieceCodec {
    type Item = proto::ObjectPieces;
    type Error = prost_codec::Error;
    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        decode_partition(&mut self.inner, &mut self.partition, src)
    }
}

#[derive(Clone, Copy, Debug)]
enum FrameKind {
    Subscription,
    Pieces {
        label: PartitionLabel,
        can_receive: bool,
    },
}

#[derive(Debug)]
struct PartitionCodec {
    observer: Observer,
    receive: Option<ReceiveCapture>,
    write: bool,
    kind: FrameKind,
    scratch: PartitionFrame,
}

impl PartitionCodec {
    fn new(observer: Option<Observer>, receive: Option<ReceiveCapture>) -> Option<Box<Self>> {
        let observer = observer?;
        let write = observer.0.observes_partition(Direction::Transmit);
        (write || receive.is_some()).then(|| {
            Box::new(Self {
                observer,
                receive,
                write,
                kind: FrameKind::Subscription,
                scratch: PartitionFrame::default(),
            })
        })
    }

    fn topic_label(&self, topic: &[u8]) -> PartitionLabel {
        if topic.is_empty() {
            PartitionLabel::UnresolvedTopic
        } else {
            self.observer.0.topic_category(topic)
        }
    }

    fn encoded(&mut self, frame: &[u8]) {
        let classified = prost_codec::wire_frame(frame)
            .is_some_and(|(prefix, body)| self.classify(prefix, body).is_some());
        self.scratch.finish(frame.len(), classified);
    }

    fn classify(&mut self, prefix: usize, mut body: &[u8]) -> Option<()> {
        self.scratch.clear();
        let (label, tags): (_, &[_]) = match self.kind {
            FrameKind::Subscription => (self.topic_label(subscription_topic(body)?), &[1]),
            FrameKind::Pieces { label, .. } => (label, &[2, 3, 4]),
        };
        self.scratch.push(prefix, label).then_some(())?;
        // Field walking is independent of opaque pieces and metadata payload lengths.
        for _ in 0..4096 {
            if body.is_empty() {
                return Some(());
            }
            let field = WireField::read(&mut body)?;
            let label = if tags.contains(&field.tag) && field.value.is_some() {
                label
            } else {
                PartitionLabel::UnknownField
            };
            self.scratch.push(field.bytes.len(), label).then_some(())?;
        }
        None
    }
}

fn subscription_topic(mut body: &[u8]) -> Option<&[u8]> {
    // A repeated identical topic remains established. Disagreement does not follow prost's
    // normalized last value for the optional accounting of the original subscription.
    let mut topic = None;
    for _ in 0..4096 {
        if body.is_empty() {
            return Some(topic.unwrap_or_default());
        }
        let field = WireField::read(&mut body)?;
        if field.tag == 1
            && let Some(value) = field.value
        {
            if topic.is_some_and(|current| current != value) {
                return Some(&[]);
            }
            topic = Some(value);
        }
    }
    None
}

fn decode_partition<M: prost::Message + Default>(
    codec: &mut prost_codec::Codec<M>,
    capture: &mut Option<Box<PartitionCodec>>,
    src: &mut BytesMut,
) -> Result<Option<M>, prost_codec::Error> {
    let Some(capture) = capture else {
        return codec.decode(src);
    };
    if capture.receive.is_none() {
        return codec.decode(src);
    }
    codec.decode_inspecting(src, |frame, prefix, _| {
        let Some(receive) = &capture.receive else {
            return;
        };
        let receipt = receive.claim(frame.len());
        if matches!(
            capture.kind,
            FrameKind::Pieces {
                can_receive: false,
                ..
            }
        ) {
            receipt.fallback(PartitionLabel::UnclassifiedIo);
            return;
        }
        let classified = frame
            .get(prefix..)
            .is_some_and(|body| capture.classify(prefix, body).is_some());
        capture.scratch.finish(frame.len(), classified);
        receipt.settle(&mut capture.scratch);
    })
}

#[derive(Debug, thiserror::Error)]
/// Errors from negotiating waggle subscription streams.
pub enum Error {
    #[error("maximum number of open streams reached")]
    MaxStreamsReached,
    #[error("Remote peer closed the stream before subscribing")]
    ClosedStream,
    #[error("Received an invalid topic subscription message: {0}")]
    InvalidSubscription(#[from] prost_codec::Error),
}

#[cfg(test)]
mod tests {
    use super::*;
    use libp2p::core::protocol_io::{ObjectBytes, ObjectKey, ObjectPath, Observe};
    use std::sync::atomic::Ordering::Relaxed;

    #[derive(Default)]
    struct Received {
        total: AtomicUsize,
        topic: AtomicUsize,
        remainder: AtomicUsize,
    }

    impl Observe for Received {
        fn received(&self, bytes: usize) {
            self.total.fetch_add(bytes, Relaxed);
        }

        fn transmitted(&self, _: usize) {}

        fn observes_object(&self, _: ObjectPath, _: &[u8]) -> bool {
            false
        }

        fn transmitted_object(&self, _: &ObjectKey, _: ObjectBytes) {}

        fn unresolved_object(&self, _: usize) {}

        fn observes_partition(&self, direction: Direction) -> bool {
            matches!(direction, Direction::Receive)
        }

        fn topic_category(&self, topic: &[u8]) -> PartitionLabel {
            assert_eq!(topic, b"observed");
            PartitionLabel::Topic(0)
        }

        fn partitioned(&self, direction: Direction, label: PartitionLabel, bytes: usize) {
            assert!(matches!(direction, Direction::Receive));
            match label {
                PartitionLabel::Topic(0) => self.topic.fetch_add(bytes, Relaxed),
                PartitionLabel::UnclassifiedIo => self.remainder.fetch_add(bytes, Relaxed),
                _ => panic!("unexpected settlement: {label:?}"),
            };
        }
    }

    #[tokio::test]
    async fn selected_subscription_bytes_survive_a_rejected_upgrade() {
        let mut encoded = BytesMut::new();
        SubscriptionCodec::new(100)
            .encode(
                TopicSubscription {
                    topic_id: b"observed".to_vec(),
                },
                &mut encoded,
            )
            .unwrap();
        let read = Arc::new(Received::default());
        let upgrade = InboundProtocol::new(100, 0, Some(Observer(read.clone())));
        let result = upgrade
            .upgrade_inbound(
                futures::io::Cursor::new(encoded.to_vec()),
                StreamProtocol::new(WAGGLE_PROTOCL),
            )
            .await;
        assert!(matches!(result, Err(Error::MaxStreamsReached)));
        assert_eq!(read.total.load(Relaxed), encoded.len());
        assert_eq!(read.topic.load(Relaxed), encoded.len());
        assert_eq!(read.remainder.load(Relaxed), 0);
    }

    #[tokio::test]
    async fn inbound_subscription_keeps_read_ahead_and_settles_wrong_direction_data() {
        let mut wire = BytesMut::new();
        SubscriptionCodec::new(100)
            .encode(
                TopicSubscription {
                    topic_id: b"observed".to_vec(),
                },
                &mut wire,
            )
            .unwrap();
        let subscription_len = wire.len();
        prost_codec::Codec::<proto::ObjectPieces>::new(100)
            .encode(
                proto::ObjectPieces {
                    object_id: vec![7].into(),
                    pieces_metadata: Some(vec![1, 2].into()),
                    pieces: None,
                },
                &mut wire,
            )
            .unwrap();
        let wrong_direction_len = wire.len() - subscription_len;
        let read = Arc::new(Received::default());
        let upgrade = InboundProtocol::new(100, 1, Some(Observer(read.clone())));
        let (_, mut pieces) = upgrade
            .upgrade_inbound(
                futures::io::Cursor::new(wire.to_vec()),
                StreamProtocol::new(WAGGLE_PROTOCL),
            )
            .await
            .unwrap();
        assert_eq!(read.total.load(Relaxed), wire.len());
        assert_eq!(read.topic.load(Relaxed), subscription_len);
        assert_eq!(read.remainder.load(Relaxed), 0);
        assert_eq!(pieces.next().await.unwrap().unwrap().object_id, vec![7]);
        drop(pieces);
        assert_eq!(read.topic.load(Relaxed), subscription_len);
        assert_eq!(read.remainder.load(Relaxed), wrong_direction_len);
    }
}
