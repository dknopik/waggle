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

//! The error codes waggle resets topic streams with.
//!
//! A stream may also be reset with one of the error codes of libp2p, see the
//! constants of [`StreamErrorCode`].

use libp2p::swarm::StreamErrorCode;

/// The node unsubscribes from the topic.
///
/// Sent by the node that opened the topic stream.
pub const UNSUBSCRIBE: StreamErrorCode = StreamErrorCode::new(0x8ef5_3bcf);

/// The node will never interact on the topic.
///
/// Sent by the node that received the topic stream. The stream cannot be
/// opened again.
pub const NOT_INTERESTED: StreamErrorCode = StreamErrorCode::new(0x8ef5_3bd0);
