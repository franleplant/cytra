//! Streamed bodies inside the host: request bodies from the public listener,
//! streamed actor responses, outbound fetches, and the framed peer protocol
//! that carries them between nodes.
//!
//! A [`BodyStream`] is never buffered whole by the host. Producers that the
//! guest drives (a [`body-writer`]) use a bounded channel, so a slow client
//! slows the producer instead of growing memory.

use bytes::{Bytes, BytesMut};
use futures_util::{Stream, StreamExt};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use tokio::sync::mpsc;

/// Largest body the host buffers when a buffered API meets a streamed body
/// (e.g. `env.actor-fetch` to an actor that streams its response).
pub const MAX_BUFFERED: usize = 100 << 20;

/// Chunks in flight between a guest writer and its consumer.
const CHANNEL_CHUNKS: usize = 8;

type Inner = Pin<Box<dyn Stream<Item = std::io::Result<Bytes>> + Send>>;

/// A body read incrementally. An `Err` item aborts the body.
pub struct BodyStream(Inner);

impl std::fmt::Debug for BodyStream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("BodyStream")
    }
}

impl Stream for BodyStream {
    type Item = std::io::Result<Bytes>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.as_mut().poll_next(cx)
    }
}

pub fn io_err(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::other(e.to_string())
}

impl BodyStream {
    pub fn new(s: impl Stream<Item = std::io::Result<Bytes>> + Send + 'static) -> Self {
        BodyStream(Box::pin(s))
    }

    pub fn full(b: impl Into<Bytes>) -> Self {
        let b = b.into();
        if b.is_empty() {
            return Self::empty();
        }
        Self::new(futures_util::stream::iter([Ok(b)]))
    }

    pub fn empty() -> Self {
        Self::new(futures_util::stream::empty())
    }

    /// Bytes already read, then the rest of `self`.
    pub fn prepend(self, head: Bytes) -> Self {
        if head.is_empty() {
            return self;
        }
        Self::new(futures_util::stream::iter([Ok(head)]).chain(self))
    }

    /// Read the whole body, refusing more than `max` bytes.
    pub async fn collect(mut self, max: usize) -> std::io::Result<Vec<u8>> {
        let mut out = Vec::new();
        while let Some(chunk) = self.next().await {
            let chunk = chunk?;
            if out.len() + chunk.len() > max {
                return Err(io_err(format!("body larger than {max} bytes")));
            }
            out.extend_from_slice(&chunk);
        }
        Ok(out)
    }
}

/// A request body that a dispatch may need to retry with: whoever runs the
/// event takes it out. A retry is only safe while nobody has taken it.
#[derive(Clone, Default)]
pub struct SharedBody {
    slot: Arc<Mutex<Option<BodyStream>>>,
    taken: Arc<AtomicBool>,
}

impl SharedBody {
    pub fn new(s: BodyStream) -> Self {
        SharedBody {
            slot: Arc::new(Mutex::new(Some(s))),
            taken: Default::default(),
        }
    }

    pub fn take(&self) -> Option<BodyStream> {
        self.taken.store(true, Ordering::SeqCst);
        self.slot.lock().unwrap().take()
    }

    pub fn is_taken(&self) -> bool {
        self.taken.load(Ordering::SeqCst)
    }

    /// A stream that takes the body on its first poll, so a request that is
    /// never sent leaves it in place.
    pub fn lazy(&self) -> BodyStream {
        let me = self.clone();
        let mut inner: Option<BodyStream> = None;
        let mut started = false;
        BodyStream::new(futures_util::stream::poll_fn(move |cx| {
            if !started {
                started = true;
                inner = me.take();
            }
            match inner.as_mut() {
                Some(s) => s.poll_next_unpin(cx),
                None => Poll::Ready(None),
            }
        }))
    }
}

/// The producing end of a channel body. Dropped without [`finish`], the
/// consumer sees an error, so a failed handler never looks like a complete
/// response.
pub struct BodySender {
    tx: mpsc::Sender<Bytes>,
    finished: Arc<AtomicBool>,
}

impl BodySender {
    /// Waits while the consumer is behind. Fails once the consumer is gone.
    pub async fn send(&self, b: Bytes) -> Result<(), String> {
        self.tx
            .send(b)
            .await
            .map_err(|_| "the receiver of this body is gone".to_string())
    }

    pub fn finish(self) {
        self.finished.store(true, Ordering::SeqCst);
    }
}

pub fn channel() -> (BodySender, BodyStream) {
    let (tx, mut rx) = mpsc::channel::<Bytes>(CHANNEL_CHUNKS);
    let finished = Arc::new(AtomicBool::new(false));
    let f = finished.clone();
    let stream = futures_util::stream::poll_fn(move |cx| match rx.poll_recv(cx) {
        Poll::Ready(Some(b)) => Poll::Ready(Some(Ok(b))),
        Poll::Ready(None) if f.load(Ordering::SeqCst) => Poll::Ready(None),
        Poll::Ready(None) => {
            // Report the abort once, then end.
            f.store(true, Ordering::SeqCst);
            Poll::Ready(Some(Err(io_err("the body was aborted by its producer"))))
        }
        Poll::Pending => Poll::Pending,
    });
    (BodySender { tx, finished }, BodyStream::new(stream))
}

// ---------------------------------------------------------------------------
// Peer framing: `u32 big-endian length | JSON | raw body bytes`.
// ---------------------------------------------------------------------------

/// A framed peer message: the JSON head as the first chunk, then the body.
pub fn frame(json: Vec<u8>, body: Option<BodyStream>) -> BodyStream {
    let mut head = BytesMut::with_capacity(4 + json.len());
    head.extend_from_slice(&(json.len() as u32).to_be_bytes());
    head.extend_from_slice(&json);
    BodyStream::full(head.freeze()).chain_opt(body)
}

impl BodyStream {
    fn chain_opt(self, next: Option<BodyStream>) -> BodyStream {
        match next {
            Some(n) => BodyStream::new(self.chain(n)),
            None => self,
        }
    }
}

/// Split a framed message into its JSON head and the rest of the body.
pub async fn read_frame(mut s: BodyStream, max_head: usize) -> std::io::Result<(Vec<u8>, BodyStream)> {
    let mut buf = BytesMut::new();
    let mut want: Option<usize> = None;
    loop {
        if want.is_none() && buf.len() >= 4 {
            let n = u32::from_be_bytes(buf[..4].try_into().unwrap()) as usize;
            if n > max_head {
                return Err(io_err(format!("peer frame head of {n} bytes exceeds {max_head}")));
            }
            want = Some(n);
        }
        if let Some(n) = want {
            if buf.len() >= 4 + n {
                let rest = buf.split_off(4 + n).freeze();
                let json = buf[4..].to_vec();
                return Ok((json, s.prepend(rest)));
            }
        }
        match s.next().await {
            Some(chunk) => buf.extend_from_slice(&chunk?),
            None => return Err(io_err("peer frame ended before its head")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frames_round_trip_across_chunk_boundaries() {
        let framed = frame(b"{\"a\":1}".to_vec(), Some(BodyStream::full(Bytes::from_static(b"payload"))));
        let all = framed.collect(1 << 20).await.unwrap();
        // Re-chunk one byte at a time.
        let chunks: Vec<std::io::Result<Bytes>> = all.iter().map(|b| Ok(Bytes::copy_from_slice(&[*b]))).collect();
        let (json, rest) = read_frame(BodyStream::new(futures_util::stream::iter(chunks)), 1024).await.unwrap();
        assert_eq!(json, b"{\"a\":1}");
        assert_eq!(rest.collect(1024).await.unwrap(), b"payload");
    }

    #[tokio::test]
    async fn dropped_sender_aborts_and_finished_sender_ends() {
        let (tx, rx) = channel();
        tx.send(Bytes::from_static(b"x")).await.unwrap();
        drop(tx);
        assert!(rx.collect(10).await.is_err());
        let (tx, rx) = channel();
        tx.send(Bytes::from_static(b"x")).await.unwrap();
        tx.finish();
        assert_eq!(rx.collect(10).await.unwrap(), b"x");
    }
}
