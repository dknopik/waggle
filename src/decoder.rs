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

//! Decoding of the object pieces received on a subscribed topic.

use bytes::Bytes;

/// Decodes one field of the object pieces received on a subscribed topic.
///
/// [`Behaviour::subscribe`](crate::behaviour::Behaviour::subscribe) takes
/// one decoder for each field: the object id, the metadata, and the pieces.
/// The connection handlers run them, so the decoding is spread over the
/// connections' tasks, and what the application receives is decoded already.
/// One decoder is shared by all the connections.
pub trait Decoder: Send + Sync + 'static {
    /// The decoded field.
    type Output: Send + 'static;
    /// The reason a field is invalid.
    type Error: std::fmt::Display;

    /// Decodes a field from its bytes on the wire.
    ///
    /// An error ends the subscription stream the field arrived on, like any
    /// other invalid message.
    fn decode(&self, bytes: Bytes) -> Result<Self::Output, Self::Error>;
}

/// A set of object pieces of one object received from a peer on a topic,
/// with each field decoded by the [`Decoder`] the topic was subscribed with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedPieces<I, M, P> {
    pub object_id: I,
    pub metadata: Option<M>,
    pub pieces: Option<P>,
}
