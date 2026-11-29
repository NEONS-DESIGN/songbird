use crate::input::AudioStreamError;
use async_trait::async_trait;
use flume::{Receiver, RecvTimeoutError, Sender, TryRecvError};
use parking_lot::Mutex;
use ringbuf::{storage::Heap, traits::*, *};
use std::{
    collections::VecDeque,
    future::Future,
    io::{
        Error as IoError,
        ErrorKind as IoErrorKind,
        Read,
        Result as IoResult,
        Seek,
        SeekFrom,
        Write,
    },
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use symphonia::core::io::MediaSource;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncSeek, AsyncSeekExt},
    sync::Notify,
};
use tracing::warn;

// Local patch: how many times in a row the async half recreates a failing source.
const MAX_RESUME_ATTEMPTS: u32 = 5;

// Local patch: extra wait added before each further resume attempt.
const RESUME_BACKOFF: Duration = Duration::from_millis(100);

// Local patch: after a successful read, the async half is woken only once at least
// 1/WAKE_FREE_FRACTION of the ring buffer is free.
const WAKE_FREE_FRACTION: usize = 4;

struct AsyncAdapterSink {
    bytes_in: HeapProd<u8>,
    req_rx: Receiver<AdapterRequest>,
    resp_tx: Sender<AdapterResponse>,
    stream: Box<dyn AsyncMediaSource>,
    notify_rx: Arc<Notify>,
}

impl AsyncAdapterSink {
    async fn launch(mut self) {
        let mut inner_buf = vec![0u8; 32 * 1024].into_boxed_slice();
        let mut read_region = 0..0;
        let mut hit_end = false;
        let mut blocked = false;
        let mut pause_buf_moves = false;
        let mut seek_res = None;
        let mut seen_bytes = 0;
        // Local patch: consecutive failed reads which were followed by a resume.
        let mut resume_attempts = 0;
        // Local patch: requests which arrived while a read, seek or length request was waiting.
        let mut pending_msgs = VecDeque::new();

        loop {
            // if read_region is empty, refill from src.
            //  if that read is zero, tell other half.
            // if WouldBlock, block on msg acquire,
            // else non_block msg acquire.

            if !pause_buf_moves {
                if !hit_end && read_region.is_empty() && pending_msgs.is_empty() {
                    // Local patch: also wait on requests, so that a dropped reader ends this
                    // task even while the source stalls. Upstream waited for the read alone,
                    // which kept a skipped track's task and source alive until the read
                    // returned (forever, for a stalled source). A request cancels the read,
                    // which reads no bytes when cancelled, and is handled first.
                    let read = tokio::select! {
                        biased;
                        req = self.req_rx.recv_async() => match req {
                            Ok(a) => {
                                pending_msgs.push_back(a);
                                None
                            },
                            Err(_) => break,
                        },
                        res = self.stream.read(&mut inner_buf) => Some(res),
                    };
                    match read {
                        None => {},
                        Some(Ok(n)) => {
                            read_region = 0..n;
                            if n == 0 {
                                drop(self.resp_tx.send_async(AdapterResponse::ReadZero).await);
                                hit_end = true;
                            }
                            seen_bytes += n as u64;
                            resume_attempts = 0;
                        },
                        Some(Err(read_err)) => {
                            // Local patch: a source which keeps failing after a resume was
                            // retried forever, and the errors were dropped. Bound the
                            // consecutive attempts, back off between them, and log why
                            // the stream ended.
                            if resume_attempts >= MAX_RESUME_ATTEMPTS {
                                warn!(
                                    "Async stream failed after {resume_attempts} resume attempts: {read_err}"
                                );
                                break;
                            }
                            if resume_attempts > 0 {
                                tokio::time::sleep(RESUME_BACKOFF * resume_attempts).await;
                            }
                            resume_attempts += 1;

                            match self.stream.try_resume(seen_bytes).await {
                                Ok(s) => {
                                    self.stream = s;
                                },
                                Err(e) => {
                                    warn!(
                                        "Async stream read failed ({read_err}) and could not be resumed: {e}"
                                    );
                                    break;
                                },
                            }
                        },
                    }
                }

                while !read_region.is_empty() && !blocked {
                    if let Ok(n_moved) = self
                        .bytes_in
                        .write(&inner_buf[read_region.start..read_region.end])
                    {
                        read_region.start += n_moved;
                        drop(self.resp_tx.send_async(AdapterResponse::ReadOccurred).await);
                    } else {
                        blocked = true;
                    }
                }
            }

            // Local patch: also wait while a seek is in progress. Until the reader sends
            // `SeekCleared`, nothing else can be done, and `try_recv` spun without yielding.
            let msg = if let Some(a) = pending_msgs.pop_front() {
                a
            } else if blocked || hit_end || pause_buf_moves {
                // Local patch: wait on both without allocating a FuturesUnordered on every
                // wait. Requests come first; an unconsumed wake-up stays stored in `Notify`.
                tokio::select! {
                    biased;
                    req = self.req_rx.recv_async() => match req {
                        Ok(a) => a,
                        Err(_) => break,
                    },
                    () = self.notify_rx.notified() => AdapterRequest::Wake,
                }
            } else {
                match self.req_rx.try_recv() {
                    Ok(a) => a,
                    Err(TryRecvError::Empty) => continue,
                    _ => break,
                }
            };

            match msg {
                AdapterRequest::Wake => blocked = false,
                AdapterRequest::ByteLen => {
                    // Local patch: end if the reader goes away while the source is stalled.
                    let Some(len) =
                        while_connected(self.stream.byte_len(), &self.req_rx, &mut pending_msgs)
                            .await
                    else {
                        break;
                    };
                    drop(self.resp_tx.send_async(AdapterResponse::ByteLen(len)).await);
                },
                AdapterRequest::Seek(pos) => {
                    pause_buf_moves = true;
                    drop(self.resp_tx.send_async(AdapterResponse::SeekClear).await);
                    // Local patch: end if the reader goes away while the source is stalled.
                    let Some(res) =
                        while_connected(self.stream.seek(pos), &self.req_rx, &mut pending_msgs)
                            .await
                    else {
                        break;
                    };
                    seek_res = Some(res);
                    // Local patch: bytes read before the seek must not reach the reader.
                    read_region = 0..0;
                    hit_end = false;
                    if let Some(Ok(offset)) = seek_res.as_ref() {
                        seen_bytes = *offset;
                    }
                },
                AdapterRequest::SeekCleared => {
                    if let Some(res) = seek_res.take() {
                        drop(
                            self.resp_tx
                                .send_async(AdapterResponse::SeekResult(res))
                                .await,
                        );
                    }
                    pause_buf_moves = false;
                    // Local patch: the reader emptied the ring buffer before `SeekCleared`, so
                    // write at once rather than waiting for a wake-up from its next read.
                    blocked = false;
                },
            }
        }
    }
}

/// Local patch: runs `fut` to its end, queueing in `pending` the requests which arrive in the
/// meantime. Returns `None`, dropping `fut`, if the reader goes away first.
///
/// Used for the source's seek and length requests, which (unlike a read) cannot be
/// cancelled and restarted.
async fn while_connected<F: Future>(
    fut: F,
    req_rx: &Receiver<AdapterRequest>,
    pending: &mut VecDeque<AdapterRequest>,
) -> Option<F::Output> {
    tokio::pin!(fut);
    loop {
        tokio::select! {
            biased;
            out = &mut fut => return Some(out),
            req = req_rx.recv_async() => match req {
                Ok(a) => pending.push_back(a),
                Err(_) => return None,
            },
        }
    }
}

/// An adapter for converting an async media source into a synchronous one
/// usable by symphonia.
///
/// This adapter takes a source implementing `AsyncRead`, and allows the receive side to
/// pass along seek requests needed. This allows for passing bytes from exclusively `AsyncRead`
/// streams (e.g., hyper HTTP sessions) to Songbird.
pub struct AsyncAdapterStream {
    // Note: this mutex is here to appease symphonia's Send + Sync bound.
    // Only one thread should own and pull from this stream, so in practice
    // there is no contention.
    bytes_out: Mutex<HeapCons<u8>>,
    can_seek: bool,
    // Note: these are Atomic just to work around the need for
    // check_messages to take &self rather than &mut.
    finalised: AtomicBool,
    bytes_known_present: AtomicBool,
    req_tx: Sender<AdapterRequest>,
    resp_rx: Receiver<AdapterResponse>,
    notify_tx: Arc<Notify>,
    // Local patch: position of the reader. The async half reads ahead of the reader by
    // the ring buffer contents (and its own buffer), so relative seeks must be resolved
    // here rather than in the async source.
    pos: u64,
    // Local patch: how long a read waits for the async half to produce bytes before
    // failing with `TimedOut`. `None` (the default) waits as long as the source does.
    read_timeout: Option<Duration>,
    // Local patch: set once a seek or length request timed out. Its late reply could be
    // taken as the reply to a later request, and the reader position and ring buffer are
    // left mid-seek, so the stream fails every further operation.
    unusable: AtomicBool,
}

impl AsyncAdapterStream {
    /// Wrap and pull from an async file stream, with an intermediate ring-buffer of size `buf_len`
    /// between the async and sync halves.
    #[must_use]
    pub fn new(stream: Box<dyn AsyncMediaSource>, buf_len: usize) -> AsyncAdapterStream {
        let (bytes_in, bytes_out) = SharedRb::<Heap<_>>::new(buf_len).split();
        let bytes_out = bytes_out.into();
        let (resp_tx, resp_rx) = flume::unbounded();
        let (req_tx, req_rx) = flume::unbounded();
        let can_seek = stream.is_seekable();
        let notify_rx = Arc::new(Notify::new());
        let notify_tx = notify_rx.clone();

        let sink = AsyncAdapterSink {
            bytes_in,
            req_rx,
            resp_tx,
            stream,
            notify_rx,
        };
        let stream = AsyncAdapterStream {
            bytes_out,
            can_seek,
            finalised: false.into(),
            bytes_known_present: false.into(),
            req_tx,
            resp_rx,
            notify_tx,
            // Local patch: the reader starts at the beginning of the source.
            pos: 0,
            read_timeout: None,
            unusable: false.into(),
        };

        tokio::spawn(async move {
            Box::pin(sink.launch()).await;
        });

        stream
    }

    /// Local patch: fails a read with `TimedOut` once the async half has produced no bytes
    /// for `timeout`, instead of blocking the reading (mixer) thread for as long as the
    /// source stalls. `None` (the default) keeps waiting.
    ///
    /// Pick a value longer than the source's own worst case for one read (including any
    /// retries), or tracks end early: the timed-out read ends the track.
    ///
    /// Seeks and length requests use the same limit. A timed-out seek fails with `TimedOut`
    /// and leaves the stream unusable (the track then ends with the seek error), and a
    /// timed-out length request gives no length.
    #[must_use]
    pub fn with_read_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.read_timeout = timeout;
        self
    }

    fn handle_messages(&self, op: Operation) -> IoResult<Option<AdapterResponse>> {
        // Local patch: a seek or length request waits no longer than a read may (if a read
        // timeout is set). Upstream waited without a limit.
        let deadline = match op {
            Operation::Read { deadline, .. } => deadline,
            Operation::Seek | Operation::Len =>
                self.read_timeout.map(|timeout| Instant::now() + timeout),
        };

        loop {
            let msg = if let (true, Some(deadline)) = (op.will_block(), deadline) {
                // Local patch: reads run on the mixer thread, so a stalled source must not
                // block it (and every other call on it) forever.
                match self.resp_rx.recv_deadline(deadline) {
                    Ok(msg) => Some(msg),
                    Err(RecvTimeoutError::Timeout) => {
                        // Local patch: a read has no reply of its own to be mistaken later,
                        // so only a timed-out seek or length request spoils the stream.
                        if !matches!(op, Operation::Read { .. }) {
                            self.unusable.store(true, Ordering::Relaxed);
                        }
                        return Err(IoError::new(
                            IoErrorKind::TimedOut,
                            "Async half did not respond in time.",
                        ));
                    },
                    Err(RecvTimeoutError::Disconnected) => None,
                }
            } else if op.will_block() {
                self.resp_rx.recv().ok()
            } else {
                self.resp_rx.try_recv().ok()
            };

            let Some(msg) = msg else { break Ok(None) };

            // state changes
            match &msg {
                AdapterResponse::ReadZero => {
                    self.finalised.store(true, Ordering::Relaxed);
                },
                AdapterResponse::ReadOccurred => {
                    self.bytes_known_present.store(true, Ordering::Relaxed);
                },
                _ => {},
            }

            if op.expected_msg(&msg) {
                break Ok(Some(msg));
            }
        }
    }

    fn is_dropped_and_clear(&self) -> bool {
        self.resp_rx.is_empty() && self.resp_rx.is_disconnected()
    }

    fn check_dropped(&self) -> IoResult<()> {
        // Local patch: also fail at once after a timed-out seek or length request.
        if self.unusable.load(Ordering::Relaxed) {
            Err(unusable_error())
        } else if self.is_dropped_and_clear() {
            Err(dropped_error())
        } else {
            Ok(())
        }
    }
}

// Local patch: shared by `check_dropped` and the seek replies.
fn dropped_error() -> IoError {
    IoError::new(IoErrorKind::UnexpectedEof, "Async half was dropped.")
}

// Local patch: returned by every operation after a timed-out seek or length request.
fn unusable_error() -> IoError {
    IoError::new(
        IoErrorKind::TimedOut,
        "Async half timed out on an earlier request; the stream is no longer usable.",
    )
}

// Local patch: replaces the panics on a reply which does not match the request.
fn out_of_step_error() -> IoError {
    IoError::other("Async half sent a reply out of step with the request.")
}

impl Read for AsyncAdapterStream {
    fn read(&mut self, buf: &mut [u8]) -> IoResult<usize> {
        // Local patch: the ring buffer reports WouldBlock for an empty buffer, which made
        // a zero-length read wait for bytes forever once the async half was blocked.
        if buf.is_empty() {
            return Ok(0);
        }
        // Local patch: fail at once after a timed-out seek or length request.
        if self.unusable.load(Ordering::Relaxed) {
            return Err(unusable_error());
        }

        // Local patch: one deadline bounds all blocking waits of this read (if a read
        // timeout is set).
        let mut deadline = None;

        loop {
            let block = !(self.bytes_known_present.load(Ordering::Relaxed)
                || self.finalised.load(Ordering::Relaxed));
            if block && deadline.is_none() {
                deadline = self.read_timeout.map(|timeout| Instant::now() + timeout);
            }
            drop(self.handle_messages(Operation::Read { block, deadline })?);

            let mut rb = self.bytes_out.lock();
            match rb.read(buf) {
                Ok(n) => {
                    // Local patch: waking the async half on every read made it write a few
                    // bytes (and send a message) per read. It can only be waiting on a full
                    // buffer, which every read drains, so it is woken once this or a later
                    // read frees enough space, or at the latest by the WouldBlock path below.
                    // Local patch: once the end is reached, it has nothing left to write.
                    if !self.finalised.load(Ordering::Relaxed)
                        && rb.vacant_len() >= rb.capacity().get() / WAKE_FREE_FRACTION
                    {
                        self.notify_tx.notify_one();
                    }
                    // Local patch: track the reader position for relative seeks.
                    self.pos += n as u64;
                    return Ok(n);
                },
                Err(e) if e.kind() == IoErrorKind::WouldBlock => {
                    // Local patch: at the end, the async half wrote everything before
                    // `ReadZero` and waits for requests: waking it on every read is wasted.
                    if self.finalised.load(Ordering::Relaxed) {
                        return Ok(0);
                    }
                    // receive side must ABSOLUTELY be unblocked here.
                    self.notify_tx.notify_one();
                    self.bytes_known_present.store(false, Ordering::Relaxed);
                    self.check_dropped()?;
                },
                // Local patch: return other errors without printing to stdout.
                a => return a,
            }
        }
    }
}

impl Seek for AsyncAdapterStream {
    fn seek(&mut self, pos: SeekFrom) -> IoResult<u64> {
        if !self.can_seek {
            return Err(IoError::new(
                IoErrorKind::Unsupported,
                "Async half does not support seek operations.",
            ));
        }

        self.check_dropped()?;

        // Local patch: the async source is ahead of the reader, so a relative seek
        // forwarded unchanged would land at the wrong position. Resolve it against the
        // reader position instead.
        let pos = match pos {
            SeekFrom::Current(delta) =>
                SeekFrom::Start(self.pos.checked_add_signed(delta).ok_or_else(|| {
                    IoError::new(
                        IoErrorKind::InvalidInput,
                        "Seek to a negative or overflowing position.",
                    )
                })?),
            other => other,
        };

        _ = self.req_tx.send(AdapterRequest::Seek(pos));

        // wait for async to tell us that it has stopped writing,
        // then clear buf and allow async to write again.
        self.finalised.store(false, Ordering::Relaxed);
        // Local patch: answer a dropped or out-of-step async half with an error
        // rather than a panic.
        match self.handle_messages(Operation::Seek)? {
            Some(AdapterResponse::SeekClear) => {},
            None => return Err(dropped_error()),
            _ => return Err(out_of_step_error()),
        }

        let mut rb = self.bytes_out.lock();
        let cap = rb.capacity();
        rb.skip(cap.into());

        _ = self.req_tx.send(AdapterRequest::SeekCleared);

        match self.handle_messages(Operation::Seek)? {
            Some(AdapterResponse::SeekResult(a)) => {
                // Local patch: a stale ReadZero sent before the seek may have been
                // handled while waiting above and set `finalised`. The async half
                // reads again from the new position, so the end is not reached yet.
                self.finalised.store(false, Ordering::Relaxed);
                // Local patch: the reader continues from where the seek landed.
                if let Ok(new_pos) = a {
                    self.pos = new_pos;
                }
                a
            },
            None => Err(dropped_error()),
            _ => Err(out_of_step_error()),
        }
    }
}

impl MediaSource for AsyncAdapterStream {
    fn is_seekable(&self) -> bool {
        self.can_seek
    }

    fn byte_len(&self) -> Option<u64> {
        self.check_dropped().ok()?;

        _ = self.req_tx.send(AdapterRequest::ByteLen);

        // Local patch: a dropped or out-of-step async half gives no length, not a panic.
        match self.handle_messages(Operation::Len).ok()? {
            Some(AdapterResponse::ByteLen(a)) => a,
            _ => None,
        }
    }
}

enum AdapterRequest {
    Wake,
    Seek(SeekFrom),
    SeekCleared,
    ByteLen,
}

enum AdapterResponse {
    SeekResult(IoResult<u64>),
    SeekClear,
    ByteLen(Option<u64>),
    ReadZero,
    ReadOccurred,
}

#[derive(Copy, Clone)]
enum Operation {
    // Local patch: `deadline` bounds a blocking read.
    Read {
        block: bool,
        deadline: Option<Instant>,
    },
    Seek,
    Len,
}

impl Operation {
    fn will_block(self) -> bool {
        match self {
            Self::Read { block, .. } => block,
            _ => true,
        }
    }

    fn expected_msg(self, msg: &AdapterResponse) -> bool {
        match self {
            Self::Read { .. } => matches!(
                msg,
                AdapterResponse::ReadOccurred | AdapterResponse::ReadZero
            ),
            Self::Seek => matches!(
                msg,
                AdapterResponse::SeekResult(_) | AdapterResponse::SeekClear
            ),
            Self::Len => matches!(msg, AdapterResponse::ByteLen(_)),
        }
    }
}

/// An async port of symphonia's [`MediaSource`].
///
/// Streams which are not seekable should implement `AsyncSeek` such that all operations
/// fail with `Unsupported`, and implement `fn is_seekable(&self) -> { false }`.
///
/// [`MediaSource`]: MediaSource
#[async_trait]
pub trait AsyncMediaSource: AsyncRead + AsyncSeek + Send + Sync + Unpin {
    /// Returns if the source is seekable. This may be an expensive operation.
    fn is_seekable(&self) -> bool;

    /// Returns the length in bytes, if available. This may be an expensive operation.
    async fn byte_len(&self) -> Option<u64>;

    /// Tries to recreate this stream in event of an error, resuming from the given offset.
    async fn try_resume(
        &mut self,
        _offset: u64,
    ) -> Result<Box<dyn AsyncMediaSource>, AudioStreamError> {
        Err(AudioStreamError::Unsupported)
    }
}

// Local patch: regression tests for the seek fixes in this adapter.
#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    const SMALL_RING: usize = 1024;
    const LONG_LEN: usize = 64 * 1024;
    const SHORT_LEN: usize = 100;
    const PATTERN_MODULUS: usize = 251;
    const READ_LEN: usize = 16;

    #[async_trait]
    impl AsyncMediaSource for Cursor<Vec<u8>> {
        fn is_seekable(&self) -> bool {
            true
        }

        async fn byte_len(&self) -> Option<u64> {
            Some(self.get_ref().len() as u64)
        }
    }

    fn pattern(len: usize) -> Vec<u8> {
        (0..len).map(|i| (i % PATTERN_MODULUS) as u8).collect()
    }

    fn make_stream(len: usize) -> (AsyncAdapterStream, Vec<u8>) {
        let data = pattern(len);
        let source = Box::new(Cursor::new(data.clone()));
        (AsyncAdapterStream::new(source, SMALL_RING), data)
    }

    fn read_n(stream: &mut AsyncAdapterStream, n: usize) -> Vec<u8> {
        let mut out = vec![0u8; n];
        stream.read_exact(&mut out).unwrap();
        out
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ntest::timeout(10_000)]
    async fn seek_discards_prefetched_bytes() {
        let (mut stream, data) = make_stream(LONG_LEN);
        tokio::task::spawn_blocking(move || {
            assert_eq!(read_n(&mut stream, READ_LEN), data[..READ_LEN]);

            let target = 5000;
            assert_eq!(
                stream.seek(SeekFrom::Start(target as u64)).unwrap(),
                target as u64
            );
            assert_eq!(read_n(&mut stream, READ_LEN), data[target..][..READ_LEN]);
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ntest::timeout(10_000)]
    async fn seek_after_end_reads_again() {
        let (mut stream, data) = make_stream(SHORT_LEN);
        tokio::task::spawn_blocking(move || {
            let mut all = vec![];
            stream.read_to_end(&mut all).unwrap();
            assert_eq!(all, data);

            let target = 10;
            assert_eq!(
                stream.seek(SeekFrom::Start(target as u64)).unwrap(),
                target as u64
            );
            let mut rest = vec![];
            stream.read_to_end(&mut rest).unwrap();
            assert_eq!(rest, data[target..]);
        })
        .await
        .unwrap();
    }

    struct StalledSource;

    impl AsyncRead for StalledSource {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<IoResult<()>> {
            std::task::Poll::Pending
        }
    }

    impl AsyncSeek for StalledSource {
        fn start_seek(self: std::pin::Pin<&mut Self>, _position: SeekFrom) -> IoResult<()> {
            Err(IoErrorKind::Unsupported.into())
        }

        fn poll_complete(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<IoResult<u64>> {
            std::task::Poll::Ready(Err(IoErrorKind::Unsupported.into()))
        }
    }

    #[async_trait]
    impl AsyncMediaSource for StalledSource {
        fn is_seekable(&self) -> bool {
            false
        }

        async fn byte_len(&self) -> Option<u64> {
            None
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ntest::timeout(10_000)]
    async fn stalled_read_times_out() {
        const TEST_READ_TIMEOUT: Duration = Duration::from_millis(500);

        let mut stream = AsyncAdapterStream::new(Box::new(StalledSource), SMALL_RING)
            .with_read_timeout(Some(TEST_READ_TIMEOUT));
        tokio::task::spawn_blocking(move || {
            let mut buf = [0u8; READ_LEN];
            let err = stream.read(&mut buf).unwrap_err();
            assert_eq!(err.kind(), IoErrorKind::TimedOut);
        })
        .await
        .unwrap();
    }

    /// A source whose reads never complete, which records when it is dropped.
    struct StalledProbe(Arc<AtomicBool>);

    impl Drop for StalledProbe {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }

    impl AsyncRead for StalledProbe {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<IoResult<()>> {
            std::task::Poll::Pending
        }
    }

    impl AsyncSeek for StalledProbe {
        fn start_seek(self: std::pin::Pin<&mut Self>, _position: SeekFrom) -> IoResult<()> {
            Err(IoErrorKind::Unsupported.into())
        }

        fn poll_complete(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<IoResult<u64>> {
            std::task::Poll::Ready(Err(IoErrorKind::Unsupported.into()))
        }
    }

    #[async_trait]
    impl AsyncMediaSource for StalledProbe {
        fn is_seekable(&self) -> bool {
            false
        }

        async fn byte_len(&self) -> Option<u64> {
            None
        }
    }

    // Local patch: dropping the reader ends the async half even while its read stalls.
    #[tokio::test(flavor = "multi_thread")]
    #[ntest::timeout(10_000)]
    async fn dropped_reader_ends_stalled_async_half() {
        let dropped = Arc::new(AtomicBool::new(false));
        let stream = AsyncAdapterStream::new(Box::new(StalledProbe(dropped.clone())), SMALL_RING);
        // Let the async half start its read before the reader goes away.
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(stream);

        while !dropped.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    /// A seekable source whose seeks and length requests never complete, which records when
    /// it is dropped.
    struct StalledSeekSource(Cursor<Vec<u8>>, Arc<AtomicBool>);

    impl Drop for StalledSeekSource {
        fn drop(&mut self) {
            self.1.store(true, Ordering::Relaxed);
        }
    }

    impl AsyncRead for StalledSeekSource {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<IoResult<()>> {
            std::pin::Pin::new(&mut self.0).poll_read(cx, buf)
        }
    }

    impl AsyncSeek for StalledSeekSource {
        fn start_seek(self: std::pin::Pin<&mut Self>, _position: SeekFrom) -> IoResult<()> {
            Ok(())
        }

        fn poll_complete(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<IoResult<u64>> {
            std::task::Poll::Pending
        }
    }

    #[async_trait]
    impl AsyncMediaSource for StalledSeekSource {
        fn is_seekable(&self) -> bool {
            true
        }

        async fn byte_len(&self) -> Option<u64> {
            std::future::pending().await
        }
    }

    const TEST_REQUEST_TIMEOUT: Duration = Duration::from_millis(200);

    fn stalled_seek_stream() -> (AsyncAdapterStream, Arc<AtomicBool>) {
        let dropped = Arc::new(AtomicBool::new(false));
        let source = StalledSeekSource(Cursor::new(pattern(SHORT_LEN)), dropped.clone());
        let stream = AsyncAdapterStream::new(Box::new(source), SMALL_RING)
            .with_read_timeout(Some(TEST_REQUEST_TIMEOUT));
        (stream, dropped)
    }

    async fn wait_until_dropped(dropped: &AtomicBool) {
        while !dropped.load(Ordering::Relaxed) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }

    // Local patch: with a read timeout, a stalled seek fails, every later operation fails
    // at once, and dropping the reader ends the async half stuck in the seek.
    #[tokio::test(flavor = "multi_thread")]
    #[ntest::timeout(10_000)]
    async fn timed_out_seek_makes_stream_unusable() {
        let (mut stream, dropped) = stalled_seek_stream();
        let stream = tokio::task::spawn_blocking(move || {
            let err = stream.seek(SeekFrom::Start(1)).unwrap_err();
            assert_eq!(err.kind(), IoErrorKind::TimedOut);

            let started = Instant::now();
            let mut buf = [0u8; READ_LEN];
            assert!(stream.read(&mut buf).is_err());
            assert!(stream.seek(SeekFrom::Start(0)).is_err());
            assert_eq!(stream.byte_len(), None);
            assert!(started.elapsed() < TEST_REQUEST_TIMEOUT);
            stream
        })
        .await
        .unwrap();

        drop(stream);
        wait_until_dropped(&dropped).await;
    }

    // Local patch: the same for a stalled length request.
    #[tokio::test(flavor = "multi_thread")]
    #[ntest::timeout(10_000)]
    async fn timed_out_length_request_makes_stream_unusable() {
        let (mut stream, dropped) = stalled_seek_stream();
        let stream = tokio::task::spawn_blocking(move || {
            assert_eq!(stream.byte_len(), None);

            let started = Instant::now();
            assert!(stream.seek(SeekFrom::Start(1)).is_err());
            assert!(started.elapsed() < TEST_REQUEST_TIMEOUT);
            stream
        })
        .await
        .unwrap();

        drop(stream);
        wait_until_dropped(&dropped).await;
    }

    struct FailingSource(Arc<std::sync::atomic::AtomicU32>);

    impl AsyncRead for FailingSource {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<IoResult<()>> {
            std::task::Poll::Ready(Err(IoErrorKind::ConnectionReset.into()))
        }
    }

    impl AsyncSeek for FailingSource {
        fn start_seek(self: std::pin::Pin<&mut Self>, _position: SeekFrom) -> IoResult<()> {
            Err(IoErrorKind::Unsupported.into())
        }

        fn poll_complete(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<IoResult<u64>> {
            std::task::Poll::Ready(Err(IoErrorKind::Unsupported.into()))
        }
    }

    #[async_trait]
    impl AsyncMediaSource for FailingSource {
        fn is_seekable(&self) -> bool {
            false
        }

        async fn byte_len(&self) -> Option<u64> {
            None
        }

        async fn try_resume(
            &mut self,
            _offset: u64,
        ) -> Result<Box<dyn AsyncMediaSource>, AudioStreamError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(Box::new(FailingSource(self.0.clone())))
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ntest::timeout(10_000)]
    async fn failing_source_stops_resuming() {
        let resumes = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let source = Box::new(FailingSource(resumes.clone()));
        let mut stream = AsyncAdapterStream::new(source, SMALL_RING);
        tokio::task::spawn_blocking(move || {
            let mut buf = [0u8; READ_LEN];
            let err = stream.read(&mut buf).unwrap_err();
            assert_eq!(err.kind(), IoErrorKind::UnexpectedEof);
        })
        .await
        .unwrap();
        assert_eq!(resumes.load(Ordering::Relaxed), MAX_RESUME_ATTEMPTS);
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ntest::timeout(10_000)]
    async fn small_reads_drain_whole_stream() {
        const ODD_READ_LEN: usize = 7;
        let (mut stream, data) = make_stream(LONG_LEN);
        tokio::task::spawn_blocking(move || {
            let mut all = Vec::with_capacity(LONG_LEN);
            let mut buf = [0u8; ODD_READ_LEN];
            loop {
                let n = stream.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                all.extend_from_slice(&buf[..n]);
            }
            assert_eq!(all, data);
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ntest::timeout(10_000)]
    async fn zero_length_read_returns_at_once() {
        let (mut stream, data) = make_stream(LONG_LEN);
        tokio::task::spawn_blocking(move || {
            assert_eq!(read_n(&mut stream, READ_LEN), data[..READ_LEN]);
            assert_eq!(stream.read(&mut []).unwrap(), 0);
            assert_eq!(read_n(&mut stream, READ_LEN), data[READ_LEN..][..READ_LEN]);
        })
        .await
        .unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ntest::timeout(10_000)]
    async fn relative_seek_is_from_reader_position() {
        let (mut stream, data) = make_stream(LONG_LEN);
        tokio::task::spawn_blocking(move || {
            assert_eq!(read_n(&mut stream, READ_LEN), data[..READ_LEN]);

            let delta = 50;
            let expected = READ_LEN + delta;
            assert_eq!(
                stream.seek(SeekFrom::Current(delta as i64)).unwrap(),
                expected as u64
            );
            assert_eq!(read_n(&mut stream, READ_LEN), data[expected..][..READ_LEN]);

            let back = -(expected as i64);
            assert_eq!(
                stream.seek(SeekFrom::Current(back)).unwrap(),
                READ_LEN as u64
            );
            assert_eq!(read_n(&mut stream, READ_LEN), data[READ_LEN..][..READ_LEN]);

            let before_start = -(LONG_LEN as i64);
            let err = stream.seek(SeekFrom::Current(before_start)).unwrap_err();
            assert_eq!(err.kind(), IoErrorKind::InvalidInput);
        })
        .await
        .unwrap();
    }
}
