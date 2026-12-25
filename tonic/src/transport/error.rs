/*
 *
 * Copyright 2025 gRPC authors.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 *
 */

use std::{error::Error as StdError, fmt};

type Source = Box<dyn StdError + Send + Sync + 'static>;

/// Error's that originate from the client or server;
pub struct Error {
    inner: ErrorImpl,
}

struct ErrorImpl {
    kind: Kind,
    source: Option<Source>,
}

#[derive(Debug)]
pub(crate) enum Kind {
    Transport,
    #[cfg(feature = "channel")]
    ChannelClosed,
    #[cfg(feature = "channel")]
    InvalidUri,
    #[cfg(feature = "channel")]
    InvalidUserAgent,
    #[cfg(all(feature = "_tls-any", feature = "channel"))]
    InvalidTlsConfigForUds,
}

impl Error {
    pub(crate) fn new(kind: Kind) -> Self {
        Self {
            inner: ErrorImpl { kind, source: None },
        }
    }

    pub(crate) fn with(mut self, source: impl Into<Source>) -> Self {
        self.inner.source = Some(source.into());
        self
    }

    pub(crate) fn from_source(source: impl Into<crate::BoxError>) -> Self {
        Error::new(Kind::Transport).with(source)
    }

    /// Returns `true` if the local channel dispatch worker disappeared before
    /// handing the request off to the underlying transport service.
    ///
    /// This typically occurs when the Tokio runtime or executor hosting the
    /// `Channel` background worker has been shut down or dropped while the
    /// channel handle is still in use, or if the background worker task
    /// panicked before handing off the request (and on subsequent calls after a
    /// worker panic).
    ///
    /// Returns `false` for connection errors, TLS errors, remote disconnects,
    /// HTTP/2 resets, timeouts, inner-service `poll_ready` failures (which also
    /// permanently stop the worker without indicating local runtime teardown),
    /// and any failure observed after a request has been handed off to the
    /// underlying service.
    ///
    /// Callers inspect this directly on `Channel` / `Grpc::ready` errors, or by
    /// downcasting `Status::source()` to `tonic::transport::Error` on errors
    /// mapped via `Status::from_error` (including `Grpc` RPC methods).
    pub fn is_channel_closed(&self) -> bool {
        #[cfg(feature = "channel")]
        {
            matches!(self.inner.kind, Kind::ChannelClosed)
        }
        #[cfg(not(feature = "channel"))]
        {
            false
        }
    }

    #[cfg(feature = "channel")]
    pub(crate) fn new_channel_closed() -> Self {
        Error::new(Kind::ChannelClosed)
    }

    #[cfg(feature = "channel")]
    pub(crate) fn from_channel_error(source: impl Into<crate::BoxError>) -> Self {
        let source = source.into();
        if source.is::<tower::buffer::error::Closed>() {
            Error::new(Kind::ChannelClosed).with(source)
        } else {
            Error::new(Kind::Transport).with(source)
        }
    }

    #[cfg(feature = "channel")]
    pub(crate) fn new_invalid_uri() -> Self {
        Error::new(Kind::InvalidUri)
    }

    #[cfg(feature = "channel")]
    pub(crate) fn new_invalid_user_agent() -> Self {
        Error::new(Kind::InvalidUserAgent)
    }

    fn description(&self) -> &str {
        match &self.inner.kind {
            Kind::Transport => "transport error",
            #[cfg(feature = "channel")]
            Kind::ChannelClosed => "channel closed",
            #[cfg(feature = "channel")]
            Kind::InvalidUri => "invalid URI",
            #[cfg(feature = "channel")]
            Kind::InvalidUserAgent => "user agent is not a valid header value",
            #[cfg(all(feature = "_tls-any", feature = "channel"))]
            Kind::InvalidTlsConfigForUds => "cannot apply TLS config for unix domain socket",
        }
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut f = f.debug_tuple("tonic::transport::Error");

        f.field(&self.inner.kind);

        if let Some(source) = &self.inner.source {
            f.field(source);
        }

        f.finish()
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.description())
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.inner
            .source
            .as_ref()
            .map(|source| &**source as &(dyn StdError + 'static))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transport_error_is_not_channel_closed() {
        let err = Error::from_source(std::io::Error::other("boom"));
        assert!(!err.is_channel_closed());
    }
}
