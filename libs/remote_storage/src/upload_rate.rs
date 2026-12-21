//! A cap on how fast one client sends to the store.
//!
//! Without one, every upload sends as fast as the link lets it, and a client on a slow link (a
//! home or office uplink, shared with other people) fills it for as long as it has data: a backlog
//! of gigabytes takes the link for hours, and the uploads, which all share it, each crawl and each
//! restart from their first byte when a timer or a middlebox ends them.
//!
//! The cap is one [`UploadRate`] for a client (an `S3Bucket`), shared by all its uploads. Each
//! upload's body goes through [`Throttled`], which holds a chunk back until the rate allows it.
//! The rate is the average over the time the uploads run: no credit builds up while there is
//! nothing to send, so an upload after a quiet hour does not start with a burst.

use std::future::Future;
use std::io;
use std::num::NonZeroU64;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use bytes::Bytes;
use futures_util::Stream;
use tokio::time::{Instant, Sleep};

/// A debt shorter than this is not waited for (it is carried into the next chunk's wait), so that
/// a fast cap does not cost a timer for each small chunk.
const MIN_WAIT: Duration = Duration::from_millis(2);

/// The send rate all uploads of one client share.
#[derive(Debug)]
pub struct UploadRate {
    bytes_per_second: NonZeroU64,
    /// When the bytes already given out are all sent: the earliest the next chunk may start.
    next_free: Mutex<Instant>,
}

impl UploadRate {
    pub fn new(bytes_per_second: NonZeroU64) -> Self {
        Self {
            bytes_per_second,
            next_free: Mutex::new(Instant::now()),
        }
    }

    /// Reserves the time `len` bytes take at the rate, after those given out before, and returns when
    /// the chunk may start. Chunks of several uploads queue behind one another in the order they ask.
    fn reserve(&self, len: usize) -> Instant {
        let cost = Duration::from_nanos(
            (len as u128 * 1_000_000_000 / u128::from(self.bytes_per_second.get()))
                .try_into()
                .unwrap_or(u64::MAX),
        );
        let mut next_free = self.next_free.lock().unwrap();
        let start = (*next_free).max(Instant::now());
        *next_free = start + cost;
        start
    }
}

pin_project_lite::pin_project! {
    /// A stream of chunks that yields each no faster than its [`UploadRate`] allows.
    pub(crate) struct Throttled<S> {
        #[pin]
        inner: S,
        rate: Option<Arc<UploadRate>>,
        #[pin]
        wait: Option<Sleep>,
        held: Option<Bytes>,
    }
}

impl<S> Throttled<S> {
    /// No rate: the chunks pass as they come.
    pub(crate) fn new(inner: S, rate: Option<Arc<UploadRate>>) -> Self {
        Self {
            inner,
            rate,
            wait: None,
            held: None,
        }
    }
}

impl<S: Stream<Item = io::Result<Bytes>>> Stream for Throttled<S> {
    type Item = io::Result<Bytes>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        loop {
            if let Some(wait) = this.wait.as_mut().as_pin_mut() {
                ready!(wait.poll(cx));
                this.wait.set(None);
                let chunk = this.held.take().expect("a chunk is held while waiting");
                return Poll::Ready(Some(Ok(chunk)));
            }
            match ready!(this.inner.as_mut().poll_next(cx)) {
                Some(Ok(chunk)) => {
                    let Some(rate) = this.rate else {
                        return Poll::Ready(Some(Ok(chunk)));
                    };
                    let start = rate.reserve(chunk.len());
                    if start.saturating_duration_since(Instant::now()) < MIN_WAIT {
                        return Poll::Ready(Some(Ok(chunk)));
                    }
                    *this.held = Some(chunk);
                    this.wait.set(Some(tokio::time::sleep_until(start)));
                }
                other => return Poll::Ready(other),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt;

    use super::*;

    const MIB: usize = 1 << 20;

    fn rate(bytes_per_second: u64) -> Arc<UploadRate> {
        Arc::new(UploadRate::new(NonZeroU64::new(bytes_per_second).unwrap()))
    }

    /// `total` bytes in chunks of 32 KiB, as the callers read their files.
    fn body(total: usize) -> impl Stream<Item = io::Result<Bytes>> + Send + Sync + 'static {
        futures_util::stream::iter(
            (0..total / (32 * 1024)).map(|_| Ok(Bytes::from(vec![0u8; 32 * 1024]))),
        )
    }

    async fn drain(stream: impl Stream<Item = io::Result<Bytes>>) -> usize {
        let mut stream = std::pin::pin!(stream);
        let mut sent = 0;
        while let Some(chunk) = stream.next().await {
            sent += chunk.unwrap().len();
        }
        sent
    }

    #[tokio::test(start_paused = true)]
    async fn a_body_takes_as_long_as_the_rate_says() {
        let started = Instant::now();
        let sent = drain(Throttled::new(body(10 * MIB), Some(rate(MIB as u64)))).await;
        let took = started.elapsed();
        assert_eq!(sent, 10 * MIB);
        // 10 MiB at 1 MiB/s; the first chunk goes at once, so a little under
        assert!(took >= Duration::from_millis(9_900), "took {took:?}");
        assert!(took <= Duration::from_millis(10_100), "took {took:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn uploads_that_run_together_share_the_rate() {
        let shared = rate(MIB as u64);
        let started = Instant::now();
        let (a, b, c) = tokio::join!(
            drain(Throttled::new(body(4 * MIB), Some(shared.clone()))),
            drain(Throttled::new(body(4 * MIB), Some(shared.clone()))),
            drain(Throttled::new(body(4 * MIB), Some(shared.clone()))),
        );
        let took = started.elapsed();
        assert_eq!(a + b + c, 12 * MIB);
        // 12 MiB through one 1 MiB/s cap, not 4 s as three separate caps would take
        assert!(took >= Duration::from_millis(11_900), "took {took:?}");
        assert!(took <= Duration::from_millis(12_100), "took {took:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn an_idle_hour_buys_no_burst() {
        let shared = rate(MIB as u64);
        assert_eq!(
            drain(Throttled::new(body(MIB), Some(shared.clone()))).await,
            MIB
        );
        tokio::time::sleep(Duration::from_secs(3600)).await;
        let started = Instant::now();
        assert_eq!(
            drain(Throttled::new(body(4 * MIB), Some(shared))).await,
            4 * MIB
        );
        assert!(
            started.elapsed() >= Duration::from_millis(3_900),
            "took {:?}",
            started.elapsed()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn without_a_rate_nothing_waits() {
        let started = Instant::now();
        assert_eq!(drain(Throttled::new(body(10 * MIB), None)).await, 10 * MIB);
        assert_eq!(started.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn an_error_in_the_body_passes_through_at_once() {
        let failing = futures_util::stream::iter(vec![Err(io::Error::other("disk"))]);
        let mut stream = std::pin::pin!(Throttled::new(failing, Some(rate(1))));
        assert!(stream.next().await.unwrap().is_err());
        assert!(stream.next().await.is_none());
    }
}
