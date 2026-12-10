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

use asynchronous_codec::{Decoder, Encoder, Framed};
use bytes::BytesMut;
use futures::{FutureExt, SinkExt, StreamExt, future::BoxFuture};
use libp2p::{
    Stream, StreamProtocol,
    core::upgrade::{InboundUpgrade, OutboundUpgrade, UpgradeInfo},
    futures::{AsyncRead, AsyncWrite},
    swarm::{StreamErrorCode, StreamReset},
};

const WAGGLE_PROTOCOL: &str = "/waggle/1.0";

/// The maximum length in bytes of a topic id.
pub const MAX_TOPIC_ID_LEN: usize = 1024;

/// The maximum size in bytes of an encoded [`proto::TopicSubscription`]: a
/// topic id of [`MAX_TOPIC_ID_LEN`] bytes, with its tag and its length.
const MAX_SUBSCRIPTION_SIZE: usize = MAX_TOPIC_ID_LEN + 3;

/// The error code the remote reset the stream with, if `error` reports a
/// reset by the remote.
///
/// This is [`StreamErrorCode::NO_ERROR`] if the remote sent none, or if the
/// stream muxer does not transmit error codes.
pub(crate) fn reset_code(error: &prost_codec::Error) -> Option<StreamErrorCode> {
    StreamReset::from_error(error).map(|reset| reset.code())
}

/// Whether `error` reports a message that is invalid or too large, as opposed
/// to a failure of the stream.
pub(crate) fn is_invalid_message(error: &prost_codec::Error) -> bool {
    std::error::Error::source(error)
        .and_then(|source| source.downcast_ref::<std::io::Error>())
        .is_some_and(|error| error.kind() == std::io::ErrorKind::InvalidData)
}

/// Protocol upgrade of the streams the remote opens. On negotiation, reads
/// the remote's [`proto::TopicSubscription`], and creates a framed substream
/// for encoding protobuf messages.
#[derive(Debug, Clone)]
pub struct InboundProtocol {
    max_protobuf_size: usize,
}

impl InboundProtocol {
    pub(crate) fn new(max_protobuf_size: usize) -> Self {
        Self { max_protobuf_size }
    }
}

impl UpgradeInfo for InboundProtocol {
    type Info = StreamProtocol;
    type InfoIter = iter::Once<StreamProtocol>;

    fn protocol_info(&self) -> Self::InfoIter {
        iter::once(StreamProtocol::new(WAGGLE_PROTOCOL))
    }
}

impl InboundUpgrade<Stream> for InboundProtocol {
    /// The topic the remote subscribed to, and the stream to send its pieces
    /// on.
    type Output = (Vec<u8>, Framed<Stream, PieceCodec>);
    type Error = Error;
    type Future = BoxFuture<'static, Result<Self::Output, Self::Error>>;

    fn upgrade_inbound(self, stream: Stream, _: Self::Info) -> Self::Future {
        async move {
            let mut framed = Framed::new(stream, SubscriptionCodec::new());
            let error = match framed.next().await {
                Some(Ok(subscription)) if subscription.topic_id.len() <= MAX_TOPIC_ID_LEN => {
                    let parts = framed
                        .into_parts()
                        .map_codec(|_| PieceCodec::new(self.max_protobuf_size));
                    return Ok((subscription.topic_id, Framed::from_parts(parts)));
                }
                Some(Ok(_)) => Error::TopicIdTooLong,
                // The remote reset the stream: there is nothing left to reset.
                Some(Err(error)) if reset_code(&error).is_some() => {
                    return Err(Error::InvalidSubscription(error));
                }
                Some(Err(error)) => Error::InvalidSubscription(error),
                None => return Err(Error::ClosedStream),
            };
            framed
                .into_inner()
                .reset(StreamErrorCode::PROTOCOL_VIOLATION);
            Err(error)
        }
        .boxed()
    }
}

/// Protocol upgrade of the streams we open. On negotiation, sends our
/// [`proto::TopicSubscription`], and creates a framed substream for decoding
/// protobuf messages.
#[derive(Debug)]
pub struct OutboundProtocol {
    pub(crate) max_protobuf_size: usize,
    pub(crate) topic_id: Vec<u8>,
}

impl UpgradeInfo for OutboundProtocol {
    type Info = StreamProtocol;
    type InfoIter = iter::Once<StreamProtocol>;

    fn protocol_info(&self) -> Self::InfoIter {
        iter::once(StreamProtocol::new(WAGGLE_PROTOCOL))
    }
}

impl<C> OutboundUpgrade<C> for OutboundProtocol
where
    C: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Output = (Vec<u8>, Framed<C, PieceCodec>);
    type Error = prost_codec::Error;
    type Future = BoxFuture<'static, Result<Self::Output, Self::Error>>;

    fn upgrade_outbound(self, stream: C, _: Self::Info) -> Self::Future {
        async move {
            let subscription = proto::TopicSubscription {
                topic_id: self.topic_id.clone(),
            };
            let mut framed = Framed::new(stream, SubscriptionCodec::new());
            framed.send(subscription).await?;

            let parts = framed
                .into_parts()
                .map_codec(|_| PieceCodec::new(self.max_protobuf_size));
            Ok((self.topic_id, Framed::from_parts(parts)))
        }
        .boxed()
    }
}

/// Codec for the initial [`proto::TopicSubscription`] message on a waggle substream.
#[derive(Debug)]
pub struct SubscriptionCodec {
    inner: prost_codec::Codec<proto::TopicSubscription>,
}

impl SubscriptionCodec {
    /// Creates a new `SubscriptionCodec`, which reads subscriptions to
    /// topics with an id of up to [`MAX_TOPIC_ID_LEN`] bytes.
    pub fn new() -> Self {
        Self {
            inner: prost_codec::Codec::new(MAX_SUBSCRIPTION_SIZE),
        }
    }
}

impl Default for SubscriptionCodec {
    fn default() -> Self {
        Self::new()
    }
}

impl Encoder for SubscriptionCodec {
    type Item<'a> = proto::TopicSubscription;
    type Error = prost_codec::Error;
    fn encode(&mut self, item: Self::Item<'_>, dst: &mut BytesMut) -> Result<(), Self::Error> {
        self.inner.encode(item, dst)
    }
}
impl Decoder for SubscriptionCodec {
    type Item = proto::TopicSubscription;
    type Error = prost_codec::Error;
    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        self.inner.decode(src)
    }
}

/// Codec for [`proto::ObjectPieces`] messages on an established waggle substream.
#[derive(Debug)]
pub struct PieceCodec {
    inner: prost_codec::Codec<proto::ObjectPieces>,
}

impl PieceCodec {
    /// Creates a new `PieceCodec` with the given maximum protobuf message size.
    pub fn new(max_protobuf_size: usize) -> Self {
        Self {
            inner: prost_codec::Codec::new(max_protobuf_size),
        }
    }
}

impl Encoder for PieceCodec {
    type Item<'a> = proto::ObjectPieces;
    type Error = prost_codec::Error;
    fn encode(&mut self, item: Self::Item<'_>, dst: &mut BytesMut) -> Result<(), Self::Error> {
        self.inner.encode(item, dst)
    }
}

impl Decoder for PieceCodec {
    type Item = proto::ObjectPieces;
    type Error = prost_codec::Error;
    fn decode(&mut self, src: &mut BytesMut) -> Result<Option<Self::Item>, Self::Error> {
        self.inner.decode(src)
    }
}

#[derive(Debug, thiserror::Error)]
/// Errors from negotiating the subscription streams the remote opens.
pub enum Error {
    #[error("Remote peer closed the stream before subscribing")]
    ClosedStream,
    #[error("Received an invalid topic subscription message: {0}")]
    InvalidSubscription(#[from] prost_codec::Error),
    #[error("Received a subscription to a topic with an id of more than {MAX_TOPIC_ID_LEN} bytes")]
    TopicIdTooLong,
}
