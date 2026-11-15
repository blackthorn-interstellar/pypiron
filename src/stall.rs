//! Bounds on how long one client can hold a response open. A handler deadline
//! ends when the handler returns its `Response`; a streamed body is sent after
//! that, and hyper has no write timeout, so a client that stops reading (or
//! reads a byte a minute) would otherwise keep the connection — and the file
//! handle or storage stream behind the body — for as long as it liked.
//!
//! Two bounds, both needed: [`StallGuard`] ends a connection whose socket takes
//! nothing for a whole stall window (a body is never polled while the socket is
//! full, so only the socket can see that), and [`Deadline`] ends a body that is
//! still being sent past a total limit (the trickle that never quite stalls).

use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use hyper::body::{Body, Frame, SizeHint};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::{Instant, Sleep},
};

/// A socket whose writes fail once the peer has accepted nothing for `limit`.
pub(crate) struct StallGuard<T> {
    io: T,
    limit: Duration,
    /// Armed while a write is pending; `None` whenever the last write moved.
    stalled: Option<Pin<Box<Sleep>>>,
}

impl<T> StallGuard<T> {
    pub(crate) fn new(io: T, limit: Duration) -> Self {
        Self {
            io,
            limit,
            stalled: None,
        }
    }

    fn watch<R>(
        &mut self,
        cx: &mut Context<'_>,
        write: Poll<io::Result<R>>,
    ) -> Poll<io::Result<R>> {
        if write.is_ready() {
            self.stalled = None;
            return write;
        }
        let limit = self.limit;
        let timer = self
            .stalled
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(limit)));
        match timer.as_mut().poll(cx) {
            Poll::Ready(()) => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "client stopped reading the response",
            ))),
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for StallGuard<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for StallGuard<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let write = Pin::new(&mut self.io).poll_write(cx, buf);
        self.watch(cx, write)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let write = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.watch(cx, write)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let flush = Pin::new(&mut self.io).poll_flush(cx);
        self.watch(cx, flush)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// A response body that errors — closing its connection — once `limit` has
/// passed since the handler returned it. Checked as each frame is asked for, so
/// it costs no timer; the socket that stops asking is [`StallGuard`]'s.
pub(crate) struct Deadline<B> {
    body: B,
    at: Instant,
}

impl<B> Deadline<B> {
    pub(crate) fn new(body: B, limit: Duration) -> Self {
        Self {
            body,
            at: Instant::now() + limit,
        }
    }
}

impl<B> Body for Deadline<B>
where
    B: Body + Unpin,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    type Data = B::Data;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        if !self.body.is_end_stream() && Instant::now() >= self.at {
            return Poll::Ready(Some(Err("response not sent within its deadline".into())));
        }
        Pin::new(&mut self.body)
            .poll_frame(cx)
            .map(|frame| frame.map(|f| f.map_err(Into::into)))
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncWriteExt as _;

    const LIMIT: Duration = Duration::from_secs(120);

    #[tokio::test(start_paused = true)]
    async fn a_peer_that_stops_reading_ends_the_write() {
        // A 16-byte pipe nobody drains: the second write can never land.
        let (near, _far) = tokio::io::duplex(16);
        let mut guarded = StallGuard::new(near, LIMIT);
        guarded.write_all(&[0; 16]).await.expect("fits the pipe");
        let started = Instant::now();
        let err = guarded.write_all(&[0; 16]).await.expect_err("stalled");
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert_eq!(started.elapsed(), LIMIT);
    }

    #[tokio::test(start_paused = true)]
    async fn a_slow_reader_that_keeps_reading_is_not_cut_off() {
        use tokio::io::AsyncReadExt as _;
        let (near, mut far) = tokio::io::duplex(16);
        let mut guarded = StallGuard::new(near, LIMIT);
        let reader = tokio::spawn(async move {
            let mut buf = [0; 16];
            for _ in 0..4 {
                tokio::time::sleep(LIMIT - Duration::from_secs(1)).await;
                far.read_exact(&mut buf).await.expect("read");
            }
            far // kept open: the last write lands after the last read
        });
        // Each write waits just under the limit; the window restarts each time.
        guarded.write_all(&[0; 16 * 5]).await.expect("no stall");
        reader.await.expect("reader");
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_still_being_sent_past_its_deadline_errors() {
        use futures::StreamExt as _;
        let chunks = futures::stream::iter(0..3).then(|_| async {
            tokio::time::sleep(Duration::from_secs(50)).await;
            Ok::<_, std::io::Error>(axum::body::Bytes::from_static(b"x"))
        });
        let body = Deadline::new(axum::body::Body::from_stream(chunks), LIMIT);
        let mut frames = axum::body::Body::new(body).into_data_stream();
        assert!(frames.next().await.expect("first").is_ok());
        assert!(frames.next().await.expect("second").is_ok());
        // 100 s in; the third chunk would land at 150 s, past the deadline.
        assert!(frames.next().await.expect("third").is_err());
    }

    #[test]
    fn a_sized_body_keeps_its_length() {
        let body = Deadline::new(axum::body::Body::from("hello"), LIMIT);
        assert_eq!(body.size_hint().exact(), Some(5));
    }
}
