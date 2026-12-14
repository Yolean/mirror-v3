//! Core mirror loop and trait surface.
//!
//! The loop is generic over [`Source`] and [`Sink`]. The single
//! correctness invariant is enforced here, in [`run_mirror`]:
//!
//! 1. On startup, ask the sink for `next_expected_offset()`. That is
//!    the source offset we will seek to and the source offset we will
//!    refuse to write anything else at.
//! 2. Every record produced by the source must carry that same offset
//!    (`Record::source_offset`). A gap is a hard error.
//! 3. The sink is contracted to write the record only if the
//!    destination is still at exactly `record.source_offset`, and to
//!    error otherwise.
//! 4. On an idle poll (no record available), we re-read the sink's
//!    `next_expected_offset()` and require it to still equal what we
//!    expect. This catches external topic resets / out-of-band writes.

use std::sync::Arc;

use async_trait::async_trait;
use thiserror::Error;

pub mod cache;
pub mod mock;
pub mod tee;
pub mod testing;

pub use cache::{CacheBinding, CacheState, MirrorStatus, MirrorStatusSnapshot};
pub use tee::TeeSink;

/// Per-mirror Prometheus labels. `topic` and `partition` identify the
/// data stream and join with broker-side exporters (kafka_exporter,
/// etc.); `mirror` is the mirror's name, because one process may run
/// two mirrors of one partition (a cache and a backup of the same
/// topic), whose series would otherwise overwrite each other.
#[derive(Debug, Clone)]
pub struct MetricLabels {
    pub topic: String,
    pub partition: u32,
    pub mirror: String,
}

tokio::task_local! {
    /// Set by the supervisor (mirror-bin) inside the spawn closure so
    /// every metric emitted from this mirror's loop and sink is
    /// automatically labeled with `topic`, `partition` and `mirror`. If
    /// unset (e.g. inside `cargo test` outside the supervisor), the
    /// labels fall back to `unknown` / `0` / `unknown` via
    /// [`current_labels`].
    pub static MIRROR_LABELS: MetricLabels;
}

/// Resolve the current mirror's labels from the task-local as
/// `(topic, partition_as_string, mirror)`, falling back to
/// `("unknown", "0", "unknown")` when no scope is set.
pub fn current_labels() -> (String, String, String) {
    MIRROR_LABELS
        .try_with(|l| (l.topic.clone(), l.partition.to_string(), l.mirror.clone()))
        .unwrap_or_else(|_| ("unknown".into(), "0".into(), "unknown".into()))
}

/// A record in transit. `source_offset` is the partition offset on
/// the *source* topic; the loop and the sink both gate on this value.
/// `topic` and `partition` are the source's identity and propagate
/// through to FS/S3 envelopes so each record is self-describing.
/// `timestamp_type` mirrors librdkafka's distinction so a future
/// replay tool can tell whether the broker assigned the timestamp
/// (LogAppendTime) or the producer did (CreateTime).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Record {
    pub topic: String,
    pub partition: i32,
    pub source_offset: u64,
    pub timestamp_ms: Option<i64>,
    pub timestamp_type: TimestampType,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub headers: Vec<Header>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimestampType {
    CreateTime,
    LogAppendTime,
    NotAvailable,
}

impl TimestampType {
    /// Canonical string used in the wire envelope (NDJSON / Parquet).
    pub fn as_str(self) -> &'static str {
        match self {
            TimestampType::CreateTime => "create_time",
            TimestampType::LogAppendTime => "log_append_time",
            TimestampType::NotAvailable => "not_available",
        }
    }

    pub fn from_wire(s: &str) -> Option<Self> {
        match s {
            "create_time" => Some(TimestampType::CreateTime),
            "log_append_time" => Some(TimestampType::LogAppendTime),
            "not_available" => Some(TimestampType::NotAvailable),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    pub key: String,
    pub value: Option<Vec<u8>>,
}

/// Which buffer trigger caused a blob sink (FS / S3) to flush. Used
/// only as a label on the `flushed batch` log line so operators can
/// tell why a given snapshot was emitted without grepping for the
/// matching threshold in the config.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FlushTrigger {
    /// `flush.max-offsets` reached: the buffer accumulated as many
    /// records as the config allows.
    MaxOffsets,
    /// `flush.max-bytes` reached: the buffered payload size hit the
    /// configured byte cap.
    MaxBytes,
    /// `flush.max-time-ms` elapsed since the first record landed in
    /// the buffer.
    MaxTime,
    /// `flush.daily.at-utc` wall-clock boundary crossed.
    Daily,
    /// Explicit `Sink::flush` (graceful shutdown, end-of-test, or any
    /// other operator-driven flush).
    Explicit,
}

impl FlushTrigger {
    pub fn as_str(self) -> &'static str {
        match self {
            FlushTrigger::MaxOffsets => "max-offsets",
            FlushTrigger::MaxBytes => "max-bytes",
            FlushTrigger::MaxTime => "max-time",
            FlushTrigger::Daily => "daily",
            FlushTrigger::Explicit => "explicit",
        }
    }
}

/// Topic-schema declaration for a record column (`key` or `value`).
///
/// This is the runtime representation shared by all sinks. The
/// validation contract is identical across destination types; how
/// each sink *stores* the column (passthrough for Kafka, base64-into-
/// Utf8 for Parquet `Bytes`, etc.) is destination-specific and lives
/// in the sink crate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ColumnType {
    /// Arbitrary bytes. No validation.
    Bytes,
    /// UTF-8 string. Non-UTF-8 input is a hard error pointing at the
    /// offending source offset.
    #[default]
    Utf8,
    /// UTF-8 string carrying a JSON document. Validation enforces
    /// UTF-8 only; the payload is *not* parsed.
    Json,
    /// UTF-8 string carrying a JSON document, parseability-gated. In
    /// addition to the UTF-8 check the payload is fed through
    /// `serde_json` (with `IgnoredAny`, so no `Value` tree is
    /// allocated) and unparseable input is a hard error.
    JsonParseable,
}

impl ColumnType {
    /// Run the validation contract for this column type against a
    /// single payload. `None` is always valid (null columns).
    /// `column` and `source_offset` appear in error messages so the
    /// operator can find the offending record.
    pub fn validate(
        &self,
        column: &str,
        source_offset: u64,
        payload: Option<&[u8]>,
    ) -> Result<(), String> {
        let Some(bytes) = payload else {
            return Ok(());
        };
        match self {
            ColumnType::Bytes => Ok(()),
            ColumnType::Utf8 | ColumnType::Json => {
                std::str::from_utf8(bytes).map(|_| ()).map_err(|e| {
                    format!("{column} at source offset {source_offset} is not valid UTF-8: {e}")
                })
            }
            ColumnType::JsonParseable => {
                let s = std::str::from_utf8(bytes).map_err(|e| {
                    format!("{column} at source offset {source_offset} is not valid UTF-8: {e}")
                })?;
                serde_json::from_str::<serde::de::IgnoredAny>(s)
                    .map(|_| ())
                    .map_err(|e| {
                        format!(
                            "{column} at source offset {source_offset} is not parseable JSON: {e}"
                        )
                    })
            }
        }
    }
}

/// A Kafka-shaped record stream pinned to one (topic, partition).
// async_trait marks the boxed future of each default method #[must_use];
// clippy 1.99 flags that as double_must_use in the expansion.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait Source: Send {
    /// Position the source so the next `poll_one` returns the record
    /// at `next_offset` (or `None` until one is available).
    async fn seek(&mut self, next_offset: u64) -> Result<(), SourceError>;

    /// Wait up to an implementation-defined poll timeout for the next
    /// record. `Ok(None)` means the window elapsed without one - the
    /// loop will use that as a heartbeat to revalidate the sink.
    async fn poll_one(&mut self) -> Result<Option<Record>, SourceError>;

    /// Earliest offset still retained by the source (Kafka "low
    /// watermark"). On a compacted or `delete-records`-trimmed topic
    /// this can be greater than zero. The run loop consults this at
    /// startup to decide whether seeking to the sink's
    /// `next_expected_offset()` is feasible. Default `Ok(0)` is the
    /// safe choice for tests and any source that doesn't trim.
    async fn low_watermark(&mut self) -> Result<u64, SourceError> {
        Ok(0)
    }

    /// The source's high watermark (`last_offset + 1`, or `0` when
    /// empty). The run loop checks at startup that the destination is
    /// not ahead of it. The default `Ok(u64::MAX)` never trips the
    /// check (mocks).
    ///
    /// Implementations should query the broker rather than caching
    /// (same contract as [`Self::low_watermark`]). The Kafka source
    /// wraps the existing `mirror_kafka::fetch_high_watermark` helper.
    async fn high_watermark(&mut self) -> Result<u64, SourceError> {
        Ok(u64::MAX)
    }

    /// Mark every source offset strictly below `through` as
    /// processed. For Kafka, this stages the offset for a subsequent
    /// `commit_consumer_state` call so a restart of the same
    /// `group.id` resumes there rather than at the broker's high
    /// watermark.
    ///
    /// Implementations should buffer in memory; the actual broker
    /// write is driven by the supervisor's periodic commit task. The
    /// default no-op is correct for mocks and any source without a
    /// notion of committed state.
    ///
    /// Idempotent: callers may pass the same `through` repeatedly.
    /// Monotonic: implementations must ignore a `through` value
    /// lower than the last one observed (the supervisor only ever
    /// advances forward, but the contract makes that explicit so a
    /// buggy caller can't rewind committed state).
    async fn commit_through(&mut self, through: u64) -> Result<(), SourceError> {
        let _ = through;
        Ok(())
    }

    /// Read the broker's `__consumer_offsets` for this source's
    /// (`group.id`, topic, partition). Used at startup to seed the
    /// suppression threshold and the readiness gate. `Ok(None)`
    /// means "no committed offset yet" (a fresh group); the default
    /// is `Ok(None)` for mocks and any source without committed
    /// state.
    ///
    /// Not part of the run loop's hot path; called once per mirror
    /// at supervisor startup.
    async fn fetch_committed_offset(&mut self) -> Result<Option<u64>, SourceError> {
        Ok(None)
    }
}

/// Where a one-shot restore writes, one partition: unlike a [`Sink`],
/// records are sent many at a time and acknowledged later, since a
/// restore does not resume (a failed one is deleted and run again).
// async_trait marks the boxed future of each method #[must_use];
// clippy 1.99 flags that as double_must_use in the expansion.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait RestoreTarget: Send {
    /// The partition's high watermark.
    async fn high_watermark(&mut self) -> Result<u64, String>;
    /// Send `record` to be stored at `offset`. May return before it is
    /// stored; fails if a record sent earlier did not land at its
    /// offset, naming that record's offset.
    async fn send(&mut self, record: &Record, offset: u64) -> Result<(), String>;
    /// Wait until every record sent is stored at its offset.
    async fn finish(&mut self) -> Result<(), String>;
}

/// A destination for exactly-once mirroring. The sink owns the truth
/// about "where we are" - the loop trusts `next_expected_offset`.
// async_trait marks the boxed future of each default method #[must_use];
// clippy 1.99 flags that as double_must_use in the expansion.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait Sink: Send {
    /// The source offset the destination will accept next. Derived from
    /// durable destination state at open; a sink may keep it in memory
    /// afterwards (this process is the only writer), but must then
    /// verify the destination on idle calls, at a cost that does not
    /// grow with the destination (the drift check), and fail if anything
    /// else wrote to it.
    async fn next_expected_offset(&mut self) -> Result<u64, SinkError>;

    /// The highest next offset any part of the destination holds, when
    /// that is not [`Self::next_expected_offset`]: a tee reports its
    /// furthest inner sink, which neither the minimum over its inner
    /// sinks nor a replay floor below them shows. The run loop requires
    /// it not to exceed the source's high watermark at startup, right
    /// after `next_expected_offset`. `None` (the default) means
    /// `next_expected_offset` is the furthest; it is not queried again,
    /// as a query may flush or check for drift.
    async fn furthest_next_offset(&mut self) -> Result<Option<u64>, SinkError> {
        Ok(None)
    }

    /// Atomically commit `record` at exactly `record.source_offset`.
    /// MUST fail if the destination is not at that offset at the
    /// moment of write.
    async fn write(&mut self, record: Record) -> Result<(), SinkError>;

    /// Flush any buffered state so it's durable. Called on graceful
    /// shutdown. Default is a no-op for sinks that don't buffer
    /// (e.g. Kafka, where every write is durable on return).
    async fn flush(&mut self) -> Result<(), SinkError> {
        Ok(())
    }

    /// Whether this sink can correctly resume from a source whose
    /// earliest available offset is greater than the sink's
    /// `next_expected_offset()`. True for compaction:log destinations,
    /// where the destination is a key→latest-value snapshot and
    /// missing earlier offsets are harmless (their keys are either
    /// already represented in the snapshot or have been superseded
    /// by later writes). False for append-mode destinations, where
    /// missing earlier offsets mean an incomplete chain and the
    /// bootstrap must fail loudly.
    fn allows_compacted_source(&self) -> bool {
        false
    }

    /// Whether the sink accepts a record whose offset is above the next
    /// expected one: a hole in the source's offsets. Kafka leaves holes
    /// where compaction removed records and at transaction markers, and
    /// librdkafka delivers in order, so a hole is not a lost record (the
    /// source fails on an out-of-range position instead of skipping to
    /// the earliest offset). Blob destinations name objects by consumer
    /// position (`from` = previous `to` + 1, `to` = last record in the
    /// object) and record each record's true offset, so they keep the
    /// chain contiguous across holes: true. A Kafka destination cannot
    /// reproduce a hole (its next offset is always high watermark + 1),
    /// so it keeps the default false and a hole ends the mirror.
    fn allows_offset_holes(&self) -> bool {
        false
    }

    /// Called by the run loop to advance this sink's internal
    /// "next expected offset" to a higher value. The sink must update
    /// state so that:
    ///   1. the next [`Self::next_expected_offset`] call returns the
    ///      new value (idle-drift check stays consistent);
    ///   2. [`Self::write`] accepts the next incoming record at the
    ///      new value (the per-record gate stays consistent);
    ///   3. blob/file naming reflects the new value as the new
    ///      starting offset for the snapshot range.
    ///
    /// Two call sites today, both guarded by
    /// `allows_compacted_source() == true`:
    ///
    /// - **Bootstrap pre-align.** The run loop's bootstrap branch
    ///   calls this with the source's `low_watermark` when the
    ///   source has been compacted/trimmed past the sink's current
    ///   durable position (`sink.next_expected_offset() < low_watermark`).
    ///   The argument is therefore the broker's reported low
    ///   watermark.
    /// - **First-delivery alignment.** Inside the run loop, when the
    ///   broker delivers an offset *above* `expected` (the
    ///   `cleanup.policy=compact` case where `LogStartOffset = 0`
    ///   masks the actual deliverable start), this is called with
    ///   that delivered offset before the record is written.
    ///
    /// Either way the argument is "the new authoritative start offset",
    /// not specifically a watermark. Default impl is a no-op (sinks
    /// that don't override `allows_compacted_source` never see this
    /// call).
    async fn align_to_source_low_watermark(&mut self, low_watermark: u64) -> Result<(), SinkError> {
        let _ = low_watermark;
        Ok(())
    }

    /// Install a [`FlushObserver`] that will be invoked every time
    /// this sink durably commits a batch. Used by the
    /// `notify.trigger.on: destination-flush` dispatch path to learn
    /// when records are durable on the destination side without
    /// scraping logs or polling `next_expected_offset`.
    ///
    /// Default no-op - sinks without observable flushes (Kafka,
    /// mocks, in-memory) keep this default and the observer simply
    /// never fires for them. Blob sinks (FS, S3) override and call
    /// `observer.on_flushed(from, to)` after every successful
    /// flush, where `to` is the highest source offset in the
    /// just-flushed batch and `from` is the lowest. Only one
    /// observer is supported per sink instance; later installs
    /// replace earlier ones.
    fn set_flush_observer(&mut self, _observer: Arc<dyn FlushObserver>) {}

    /// Whether this sink ever fires the [`FlushObserver`] installed
    /// via [`Self::set_flush_observer`]. Blob sinks (FS, S3) return
    /// true; per-record sinks (Kafka) and mocks keep the default
    /// false. Coordinators (TeeSink's min-across-destinations for
    /// `trigger.on: destination-flush`) use this to exclude sinks
    /// whose flush watermark would otherwise sit at 0 forever and
    /// pin the min there.
    fn supports_flush_observer(&self) -> bool {
        false
    }

    /// Install a [`WriteObserver`] that fires after every successful
    /// `write`. Default no-op for sinks where the per-record signal
    /// is uninteresting or already covered by [`FlushObserver`]
    /// (FS/S3 buffer multiple records into one flush; the flush
    /// observer is the right granularity there). Kafka destination
    /// sinks override and fire on every accepted record, so the
    /// supervisor's per-destination ack tracker advances per write.
    fn set_write_observer(&mut self, _observer: Arc<dyn WriteObserver>) {}
}

/// Observer notified when a sink durably commits a batch. Lives in
/// `mirror-core` so [`Sink`] implementations (blob and tee) can
/// invoke it without depending on the notify crate. The webhook
/// dispatcher in `mirror-notify-kkv` implements this trait.
///
/// Synchronous on purpose: a flush is rare relative to records, and
/// the observer is expected to do something cheap - typically
/// enqueueing the `(from, to)` pair into an `mpsc` channel that a
/// dedicated async task drains. Doing the HTTP POST inline would
/// block the flush path and serialise destinations behind the
/// receiver's latency.
pub trait FlushObserver: Send + Sync {
    /// `from` is the lowest source offset in the just-flushed batch
    /// (inclusive). `to` is the highest (inclusive). For a tee over
    /// multiple inner sinks the values are the *combined* advance
    /// (the min across inner sinks); the observer fires only when
    /// that min strictly increases.
    fn on_flushed(&self, from: u64, to: u64);
}

/// Observer notified after a sink successfully writes a record.
/// Parallel to [`FlushObserver`] but for per-record signals; Kafka
/// destination sinks fire this after each accepted produce. Blob
/// sinks buffer writes so they use `FlushObserver` instead.
///
/// Synchronous; implementations are expected to do something cheap
/// (typically: bump an `AtomicU64` on the supervisor's per-
/// destination ack tracker).
pub trait WriteObserver: Send + Sync {
    /// `source_offset` is the offset the record carried; the
    /// destination is durable through `source_offset + 1` by the
    /// time this fires.
    fn on_written(&self, source_offset: u64);
}

/// Acknowledgement sink. Receives "everything strictly below
/// `through` has been delivered" signals from either:
/// * a notify dispatcher (after a successful drain / POST), or
/// * a supervisor-installed [`FlushObserver`] / [`WriteObserver`]
///   shim that translates per-destination flush / write events into
///   `note_through` calls.
///
/// The supervisor's per-mirror ack tracker is the canonical
/// implementation. The trait lives in `mirror-core` so notify
/// dispatchers (in `mirror-notify-kkv`) can take a
/// `Box<dyn AckSink>` without depending on `mirror-bin`.
///
/// Synchronous and idempotent. Implementations must guard against
/// regressions (callers may not be monotonic at the trait surface;
/// the AckTracker keeps a running maximum).
pub trait AckSink: Send + Sync {
    fn note_through(&self, through: u64);
}

/// Per-mirror observer of records as they flow through the loop.
/// Used to drive the opt-in `api: kkv-v1` outbound webhook surface
/// (see `WEBHOOKS.md`) without coupling the run loop to HTTP.
///
/// Contract:
/// - `on_record` is called **after** `sink.write(record)` succeeds.
///   The loop has already validated the source-offset gate, so the
///   record is guaranteed to be at the destination's authoritative
///   next-offset. A `NotifyError` returned here aborts the loop and
///   surfaces as [`MirrorError::Notify`] - same fail-fast contract as
///   [`SinkError`].
/// - `shutdown` is called once on graceful exit, after the final
///   `sink.flush`. Implementations should drain any buffered webhook
///   batches synchronously before returning.
///
/// Implementations live outside `mirror-core` so this crate stays
/// HTTP-free. The default impl (no-op) is used by every mirror that
/// doesn't opt into a `notify:` block in config.
// async_trait marks the boxed future of each default method #[must_use];
// clippy 1.99 flags that as double_must_use in the expansion.
#[allow(clippy::double_must_use)]
#[async_trait]
pub trait Notifier: Send {
    /// Observe a record that was just successfully written to the
    /// destination chain. `record` carries the same fields the sink
    /// saw; implementations should clone what they need and return
    /// promptly so they don't block the consume loop.
    async fn on_record(&mut self, record: &Record) -> Result<(), NotifyError> {
        let _ = record;
        Ok(())
    }

    /// Called once on graceful shutdown, after the final `sink.flush`.
    /// Implementations with debounce/buffer state should flush it here.
    async fn shutdown(&mut self) -> Result<(), NotifyError> {
        Ok(())
    }
}

/// Zero-cost [`Notifier`] used by every mirror that doesn't configure
/// a `notify:` block. Keeps the run loop's signature generic without
/// forcing every caller to plumb a real notifier.
#[derive(Debug, Default, Clone, Copy)]
pub struct NoOpNotifier;

#[async_trait]
impl Notifier for NoOpNotifier {}

#[derive(Debug, Error)]
pub enum SourceError {
    #[error("source transport: {0}")]
    Transport(String),
    /// The position to read from is gone from the broker: retention
    /// deleted records the mirror never read. Reading on would skip
    /// them, so it is not retried.
    #[error("source position lost: {0}")]
    PositionLost(String),
    /// The source contradicts what the mirror requires of it (a backup
    /// read back as a source, with a gap or a hole the destination
    /// cannot take). Trying again cannot fix it.
    #[error("source inconsistent: {0}")]
    Inconsistent(String),
    /// The source refused the mirror's credential, or a request it made
    /// with it (a missing ACL, a wrong password). The message names what
    /// was denied. Trying again repeats the refusal until someone changes
    /// the credential or the ACLs, so it is not retried.
    #[error("source denied: {0}")]
    Denied(String),
}

impl SourceError {
    /// Whether trying again (reopening the mirror) can succeed.
    pub fn is_transient(&self) -> bool {
        matches!(self, SourceError::Transport(_))
    }
}

#[derive(Debug, Error)]
pub enum SinkError {
    #[error("destination advanced: expected next-offset {expected}, found {actual}")]
    UnexpectedPosition { expected: u64, actual: u64 },
    /// The destination could not be reached or answered with an
    /// error; trying again can succeed.
    #[error("sink transport: {0}")]
    Transport(String),
    /// The destination contradicts what this mirror wrote or expects:
    /// an object it did not write, a missing one, a position that went
    /// back. Trying again cannot fix it.
    #[error("destination inconsistent: {0}")]
    Inconsistent(String),
    /// A record this destination cannot take (a compaction-mode mirror
    /// and a record without a UTF-8 key). It is read again after any
    /// restart, so trying again cannot fix it.
    #[error("record not accepted: {0}")]
    Rejected(String),
    /// The destination refused the mirror's credential, or a request it
    /// made with it (a missing ACL, a wrong password). The message names
    /// what was denied. Trying again repeats the refusal until someone
    /// changes the credential or the ACLs, so it is not retried.
    #[error("destination denied: {0}")]
    Denied(String),
}

impl SinkError {
    /// Whether trying again (reopening the mirror) can succeed.
    pub fn is_transient(&self) -> bool {
        matches!(self, SinkError::Transport(_))
    }

    /// The same kind of error, its message prefixed with `context` (an
    /// inner sink's name). A position mismatch becomes `Inconsistent`,
    /// which carries a message.
    pub fn context(self, context: &str) -> SinkError {
        match self {
            SinkError::Transport(m) => SinkError::Transport(format!("{context}: {m}")),
            SinkError::Rejected(m) => SinkError::Rejected(format!("{context}: {m}")),
            SinkError::Inconsistent(m) => SinkError::Inconsistent(format!("{context}: {m}")),
            SinkError::Denied(m) => SinkError::Denied(format!("{context}: {m}")),
            e @ SinkError::UnexpectedPosition { .. } => {
                SinkError::Inconsistent(format!("{context}: {e}"))
            }
        }
    }
}

/// Error produced by a [`Notifier`]. `Transport` carries a single
/// underlying failure (timeout, connrefused, http status…); `Exhausted`
/// signals that the retry budget was spent without success - the
/// `final` action in the `notify.outcomes.*` config table (`fail` for
/// this variant) decides whether the run loop should propagate the
/// error up. The notifier itself encodes that decision: an `accept` /
/// `skip` outcome simply returns `Ok(())` and never surfaces here.
#[derive(Debug, Error)]
pub enum NotifyError {
    #[error("notify transport: {0}")]
    Transport(String),
    #[error("notify retries exhausted after {attempts} attempt(s): {last_error}")]
    Exhausted { attempts: u32, last_error: String },
}

#[derive(Debug, Error)]
pub enum MirrorError {
    #[error(transparent)]
    Source(#[from] SourceError),
    #[error(transparent)]
    Sink(#[from] SinkError),
    #[error(transparent)]
    Notify(#[from] NotifyError),
    /// Source delivered an offset *below* `expected`. Always a hard
    /// error: a Kafka client bug, a producer that rewound, or a
    /// destination chain that has somehow advanced past the broker.
    #[error("source delivered offset {got}, expected at least {expected} (went backwards)")]
    SourceWentBackwards { expected: u64, got: u64 },
    /// Source delivered an offset *above* `expected` (a hole: records
    /// compacted away, or a transaction marker) and the sink cannot
    /// reproduce holes ([`Sink::allows_offset_holes`] is false: a Kafka
    /// destination).
    #[error(
        "source delivered offset {got}, expected {expected}: the source has an offset hole \
         (compaction or a transaction marker), and a Kafka destination cannot reproduce one; \
         mirror such a topic to a blob destination"
    )]
    SourceGapAboveExpected { expected: u64, got: u64 },
    /// Sink's view of next-expected-offset diverged from what we
    /// believed while we were idle. Indicates an out-of-band write or
    /// a topic reset.
    #[error("destination drift while idle: expected next-offset {expected}, found {actual}")]
    DestinationDrift { expected: u64, actual: u64 },
    /// The destination holds offsets the source does not have: the
    /// topic was recreated (a re-provisioned broker that lost its data
    /// while the destination kept its), or the partition was truncated
    /// by an unclean leader election.
    #[error(
        "the destination is ahead of the source: it continues at offset {sink_offset}, \
         but the source's high watermark is {source_hwm}. Was the topic recreated, or \
         truncated? Mirroring would append another topic's records to this chain; move the \
         destination aside or point the mirror at a fresh one"
    )]
    SinkAheadOfSource { sink_offset: u64, source_hwm: u64 },
    /// Source's earliest available offset is greater than the sink's
    /// next-expected-offset, and the sink is not willing to skip
    /// records (i.e. it's not a compaction:log destination). This
    /// fires at bootstrap on a compacted or delete-records-trimmed
    /// source topic when the mirror is configured for append mode -
    /// it would leave a gap in the destination chain, which append
    /// mode forbids.
    #[error(
        "source has been compacted past start offset: sink wants {start}, broker's earliest is {low_watermark}. \
         Either set `compaction: log` on this mirror (destination becomes a key→latest-value snapshot, \
         missing earlier offsets are harmless), or seed the destination from a backup that covers up to \
         offset {low_watermark_minus_one}."
    )]
    SourceCompactedBelowExpected {
        start: u64,
        low_watermark: u64,
        low_watermark_minus_one: u64,
    },
}

impl MirrorError {
    /// Whether trying again (reopening the mirror) can succeed: the
    /// source or a destination could not be reached. Every other error
    /// says that the source and the destination disagree, or that the
    /// configuration or the data cannot work, and repeats on every
    /// attempt.
    pub fn is_transient(&self) -> bool {
        match self {
            MirrorError::Source(e) => e.is_transient(),
            MirrorError::Sink(e) => e.is_transient(),
            _ => false,
        }
    }
}

/// How often the loop emits an INFO-level "heartbeat" log line. This
/// is the operator's `kubectl logs` heartbeat - without it, a quiet
/// mirror (no source traffic, or buffered records that haven't
/// tripped a flush trigger yet) looks indistinguishable from a stuck
/// one. Override via the `MIRROR_V3_HEARTBEAT_SECS` env var; set to
/// `0` to disable.
pub const DEFAULT_HEARTBEAT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);

/// Read the heartbeat interval from `MIRROR_V3_HEARTBEAT_SECS`,
/// falling back to [`DEFAULT_HEARTBEAT_INTERVAL`]. A value of `0`
/// disables heartbeats.
pub fn heartbeat_interval_from_env() -> std::time::Duration {
    match std::env::var("MIRROR_V3_HEARTBEAT_SECS").ok().as_deref() {
        Some(s) => match s.parse::<u64>() {
            Ok(secs) => std::time::Duration::from_secs(secs),
            Err(_) => DEFAULT_HEARTBEAT_INTERVAL,
        },
        None => DEFAULT_HEARTBEAT_INTERVAL,
    }
}

/// Drive the mirror loop until `shutdown` resolves or an error is
/// returned. On graceful shutdown, the loop calls `sink.flush()` so
/// buffered batches (FS, S3) become durable. Use
/// `std::future::pending::<()>()` for a "run forever" caller (tests).
///
/// Heartbeat interval is read from the environment; pass a fixed
/// interval via [`run_mirror_with_heartbeat`] if you need explicit
/// control (e.g. tests that want to disable heartbeats). Callers that
/// need to observe records (e.g. webhook fan-out) use
/// [`run_mirror_with_notifier`].
pub async fn run_mirror<S, K, F>(source: S, sink: K, shutdown: F) -> Result<(), MirrorError>
where
    S: Source,
    K: Sink,
    F: std::future::Future<Output = ()> + Send,
{
    run_mirror_with_heartbeat(source, sink, shutdown, heartbeat_interval_from_env()).await
}

pub async fn run_mirror_with_heartbeat<S, K, F>(
    source: S,
    sink: K,
    shutdown: F,
    heartbeat_interval: std::time::Duration,
) -> Result<(), MirrorError>
where
    S: Source,
    K: Sink,
    F: std::future::Future<Output = ()> + Send,
{
    run_mirror_with_notifier(source, sink, NoOpNotifier, shutdown, heartbeat_interval).await
}

/// Same as [`run_mirror_with_heartbeat`] but with a caller-supplied
/// [`Notifier`]. The loop calls `notifier.on_record(&record)` after
/// every successful `sink.write`, and `notifier.shutdown()` once after
/// the final `sink.flush` on graceful exit. `NotifyError`s propagate
/// as [`MirrorError::Notify`] and abort the loop - the notifier itself
/// is responsible for distinguishing "retryable, eventually accept"
/// from "fail loudly" per the `notify.outcomes.*` table.
pub async fn run_mirror_with_notifier<S, K, N, F>(
    mut source: S,
    mut sink: K,
    mut notifier: N,
    shutdown: F,
    heartbeat_interval: std::time::Duration,
) -> Result<(), MirrorError>
where
    S: Source,
    K: Sink,
    N: Notifier,
    F: std::future::Future<Output = ()> + Send,
{
    let sink_start = sink.next_expected_offset().await?;
    let low_watermark = source.low_watermark().await?;
    let high_watermark = source.high_watermark().await?;
    // Checked on the furthest destination, not on `sink_start`: a tee
    // resumes from its slowest inner sink, or from a replay floor below
    // all of them (a cache read from the low watermark, notify
    // re-delivery), and skips each inner sink up to its own position.
    // Without this, a recreated topic either delivered offset 0
    // (SourceWentBackwards, a misleading crash loop) or, once refilled
    // past the destination, got appended to the old topic's chain with
    // no error at all.
    let sink_furthest = sink.furthest_next_offset().await?.unwrap_or(sink_start);
    if sink_furthest > high_watermark {
        return Err(MirrorError::SinkAheadOfSource {
            sink_offset: sink_furthest,
            source_hwm: high_watermark,
        });
    }
    let compaction_mode = if sink.allows_compacted_source() {
        "log"
    } else {
        "append"
    };
    let expected = if sink_start < low_watermark {
        if sink.allows_compacted_source() {
            tracing::warn!(
                start_offset = sink_start,
                low_watermark,
                compaction = compaction_mode,
                "source has been compacted past start_offset; resuming from broker's earliest available offset"
            );
            // Align the sink's internal "next expected" with the
            // low watermark so the per-record gate and idle-drift
            // checks stay consistent from here on.
            sink.align_to_source_low_watermark(low_watermark).await?;
            low_watermark
        } else {
            return Err(MirrorError::SourceCompactedBelowExpected {
                start: sink_start,
                low_watermark,
                low_watermark_minus_one: low_watermark.saturating_sub(1),
            });
        }
    } else {
        sink_start
    };
    tracing::info!(
        start_offset = expected,
        sink_next_expected = sink_start,
        source_low_watermark = low_watermark,
        compaction = compaction_mode,
        "starting mirror"
    );
    source.seek(expected).await?;
    let mut expected = expected;
    let mut last_heartbeat_offset = expected;
    // `_offset_verified` carries the destination's startup position so
    // an idle mirror is visible to Prometheus.
    let (topic, partition, mirror) = current_labels();
    metrics::gauge!(
        "mirror_v3_destination_offset_verified",
        "topic" => topic.clone(),
        "partition" => partition.clone(),
        "mirror" => mirror.clone(),
    )
    .set(expected as f64);

    tokio::pin!(shutdown);
    let mut heartbeat = if heartbeat_interval.is_zero() {
        None
    } else {
        let mut iv = tokio::time::interval(heartbeat_interval);
        iv.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        Some(iv)
    };

    loop {
        tokio::select! {
            biased;
            _ = &mut shutdown => {
                tracing::info!("shutdown requested; flushing sink");
                sink.flush().await?;
                notifier.shutdown().await?;
                return Ok(());
            }
            _ = async {
                match heartbeat.as_mut() {
                    Some(iv) => { iv.tick().await; }
                    None => std::future::pending::<()>().await,
                }
            } => {
                let progressed = expected - last_heartbeat_offset;
                // Heartbeat fires per clock interval, not per record
                // batch. SRE-facing liveness is the
                // `mirror_v3_destination_offset_verified` gauge and
                // the existing `flushed batch` line; the heartbeat is
                // primarily diagnostic for the "no records arriving"
                // case. DEBUG keeps it discoverable via
                // `RUST_LOG=mirror_core=debug` without taking a slot
                // in default operator logs.
                tracing::debug!(
                    expected_offset = expected,
                    progressed,
                    "heartbeat"
                );
                last_heartbeat_offset = expected;
            }
            poll_result = source.poll_one() => {
                match poll_result? {
                    Some(record) => {
                        if record.source_offset < expected {
                            // Always a hard error: cannot rewrite a
                            // record we've already committed to the
                            // destination chain.
                            return Err(MirrorError::SourceWentBackwards {
                                expected,
                                got: record.source_offset,
                            });
                        }
                        if record.source_offset > expected {
                            if sink.allows_offset_holes() {
                                // A hole in the source's offsets:
                                // compaction removed records, or a
                                // transaction marker sits there. The
                                // sink records true offsets and keeps
                                // its chain contiguous, so only the
                                // local tracker moves.
                                //
                                // Not logged per record: a compacted
                                // topic can have a hole before every
                                // delivered record, so a log line here
                                // scales with millions of lines per
                                // restart. The counter below is the
                                // signal.
                                let (topic_l, partition_l, mirror_l) = current_labels();
                                metrics::counter!(
                                    "mirror_v3_source_offset_gap_records_total",
                                    "topic" => topic_l,
                                    "partition" => partition_l,
                                    "mirror" => mirror_l,
                                )
                                .increment(1);
                                expected = record.source_offset;
                            } else {
                                return Err(MirrorError::SourceGapAboveExpected {
                                    expected,
                                    got: record.source_offset,
                                });
                            }
                        }
                        // Clone the record so the notifier can observe
                        // it after the sink has consumed ownership.
                        // One clone per accepted record is dwarfed by
                        // the sink I/O cost; if profiling ever flags
                        // it, add a `Notifier::wants_records` gate.
                        let record_for_notify = record.clone();
                        sink.write(record).await?;
                        expected = expected
                            .checked_add(1)
                            .expect("source offset overflowed u64");
                        metrics::counter!(
                            "mirror_v3_destination_records_total",
                            "topic" => topic.clone(),
                            "partition" => partition.clone(),
                            "mirror" => mirror.clone(),
                        )
                        .increment(1);
                        // Notifier observes only after the destination
                        // chain has accepted the record. A failure
                        // here aborts the loop and surfaces as
                        // `MirrorError::Notify`.
                        notifier.on_record(&record_for_notify).await?;
                    }
                    None => {
                        let current = sink.next_expected_offset().await?;
                        if current != expected {
                            return Err(MirrorError::DestinationDrift {
                                expected,
                                actual: current,
                            });
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod column_type_tests {
    use super::ColumnType;

    #[test]
    fn null_payload_always_validates() {
        for ct in [
            ColumnType::Bytes,
            ColumnType::Utf8,
            ColumnType::Json,
            ColumnType::JsonParseable,
        ] {
            assert!(ct.validate("key", 7, None).is_ok(), "ct={ct:?}");
        }
    }

    #[test]
    fn bytes_accepts_anything() {
        assert!(ColumnType::Bytes
            .validate("value", 0, Some(&[0xff, 0xfe, 0xfd]))
            .is_ok());
    }

    #[test]
    fn utf8_rejects_non_utf8_with_offending_offset() {
        let err = ColumnType::Utf8
            .validate("value", 42, Some(&[0xff]))
            .expect_err("must reject");
        assert!(err.contains("value") && err.contains("offset 42") && err.contains("UTF-8"));
    }

    #[test]
    fn json_does_not_parse_payload() {
        // Valid UTF-8 but not parseable JSON - Json must accept it.
        assert!(ColumnType::Json
            .validate("value", 0, Some(b"{this is not json"))
            .is_ok());
    }

    #[test]
    fn json_parseable_accepts_valid_json() {
        for payload in [
            br#"{"a":1}"#.as_slice(),
            br#"[]"#.as_slice(),
            br#""s""#.as_slice(),
            br#"42"#.as_slice(),
            br#"null"#.as_slice(),
        ] {
            assert!(
                ColumnType::JsonParseable
                    .validate("value", 0, Some(payload))
                    .is_ok(),
                "valid JSON rejected: {:?}",
                std::str::from_utf8(payload)
            );
        }
    }

    #[test]
    fn json_parseable_rejects_malformed_json() {
        let err = ColumnType::JsonParseable
            .validate("value", 5, Some(b"{unbalanced"))
            .expect_err("must reject");
        assert!(
            err.contains("value") && err.contains("offset 5") && err.contains("parseable JSON")
        );
    }

    #[test]
    fn json_parseable_reports_utf8_error_before_json_error() {
        let err = ColumnType::JsonParseable
            .validate("value", 9, Some(&[0xff]))
            .expect_err("must reject");
        assert!(
            err.contains("UTF-8") && !err.contains("parseable JSON"),
            "got: {err}"
        );
    }
}
