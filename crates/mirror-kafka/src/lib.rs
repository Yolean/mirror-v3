//! Kafka source and sink for mirror-v3.
//!
//! Construction is parameterised by [`KafkaSourceConfig`] /
//! [`KafkaSinkConfig`]; transport is `rdkafka` (librdkafka under the
//! hood). The end-offset gate lives in [`KafkaSink::write`]: it queries
//! the destination high watermark, refuses to write if it has moved,
//! then asserts that the produced offset matches the source offset.
//! [`RestoreProducer`] is restore's target: in order, many records in
//! flight, every delivery checked against its offset.

#![allow(clippy::result_large_err)]

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mirror_core::{
    ColumnType, Header, Record, Sink, SinkError, Source, SourceError, TimestampType, WriteObserver,
};
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::error::RDKafkaErrorCode;
use rdkafka::message::{Header as RdHeader, Headers, Message, OwnedHeaders};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::topic_partition_list::Offset;
use rdkafka::util::Timeout;
use rdkafka::TopicPartitionList;

mod denial;
mod restore_producer;
pub use denial::Denial;
pub use restore_producer::{fetch_max_message_bytes, RestoreProducer};

use denial::{call_serving_events, serve_events, ClientEvents, EventConsumer, EventContext, Scope};

const DEFAULT_POLL_TIMEOUT: Duration = Duration::from_secs(2);
const DEFAULT_WATERMARK_TIMEOUT: Duration = Duration::from_secs(10);

/// Where and how a client reaches a cluster: `bootstrap.servers` and the
/// librdkafka properties every client of that cluster gets, such as
/// `security.protocol`, `sasl.*`, `ssl.ca.pem` and `client.rack`. Every
/// client below starts from [`KafkaConnection::client_config`] and then
/// sets its own fixed properties, which win over these.
///
/// `Debug` shows the property names and hides the values of the secret
/// ones.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct KafkaConnection {
    bootstrap_servers: String,
    properties: Vec<(String, String)>,
}

/// Properties whose values `Debug` does not show.
const SECRET_PROPERTIES: &[&str] = &[
    "sasl.password",
    "sasl.oauthbearer.client.secret",
    "ssl.key.password",
    "ssl.key.pem",
    "ssl.keystore.password",
];

impl KafkaConnection {
    /// A `PLAINTEXT` connection to `bootstrap_servers`.
    pub fn new(bootstrap_servers: impl Into<String>) -> Self {
        Self {
            bootstrap_servers: bootstrap_servers.into(),
            properties: Vec::new(),
        }
    }

    /// Add librdkafka properties; a later value for a key replaces an
    /// earlier one, as in librdkafka.
    pub fn with_properties(
        mut self,
        properties: impl IntoIterator<Item = (String, String)>,
    ) -> Self {
        self.properties.extend(properties);
        self
    }

    pub fn bootstrap_servers(&self) -> &str {
        &self.bootstrap_servers
    }

    /// The cluster and the credential's user, for a message that says
    /// which connection it is about: `host:9092 (user name)`. Never the
    /// password.
    pub fn describe(&self) -> String {
        let user = self
            .properties
            .iter()
            .rev()
            .find(|(k, _)| k == "sasl.username")
            .map(|(_, v)| v.as_str());
        match user {
            Some(user) => format!("{} (user {user})", self.bootstrap_servers),
            None => self.bootstrap_servers.clone(),
        }
    }

    /// `bootstrap.servers` and the properties, for a client to add its own to.
    pub fn client_config(&self) -> ClientConfig {
        let mut cfg = ClientConfig::new();
        cfg.set("bootstrap.servers", &self.bootstrap_servers);
        for (k, v) in &self.properties {
            cfg.set(k, v);
        }
        cfg
    }
}

impl std::fmt::Debug for KafkaConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let props: Vec<(&str, &str)> = self
            .properties
            .iter()
            .map(|(k, v)| {
                let v = if SECRET_PROPERTIES.contains(&k.as_str()) {
                    "<redacted>"
                } else if k == "ssl.ca.pem" {
                    "<pem>"
                } else {
                    v.as_str()
                };
                (k.as_str(), v)
            })
            .collect();
        f.debug_struct("KafkaConnection")
            .field("bootstrap_servers", &self.bootstrap_servers)
            .field("properties", &props)
            .finish()
    }
}

impl From<&str> for KafkaConnection {
    fn from(bootstrap_servers: &str) -> Self {
        Self::new(bootstrap_servers)
    }
}

impl From<String> for KafkaConnection {
    fn from(bootstrap_servers: String) -> Self {
        Self::new(bootstrap_servers)
    }
}

impl From<&String> for KafkaConnection {
    fn from(bootstrap_servers: &String) -> Self {
        Self::new(bootstrap_servers.as_str())
    }
}

/// Fetch the high watermark for `(topic, partition)` against
/// `conn`. One-shot; intended for the `status` subcommand and
/// other introspection callers. Sync call — wrap in spawn_blocking
/// for async contexts.
pub fn fetch_high_watermark(
    conn: &KafkaConnection,
    topic: &str,
    partition: i32,
    timeout: Duration,
) -> Result<u64, KafkaError> {
    let (_low, high) = fetch_watermarks(conn, topic, partition, timeout)?;
    Ok(high)
}

/// Read the record at `offset` of `(topic, partition)`: what a resumed
/// restore compares with the record it would have produced there. A
/// record that retention or compaction removed is [`KafkaError::Gone`]
/// (`auto.offset.reset=error`, as for the source: never a silent jump to
/// another offset). Sync call: wrap in spawn_blocking for async contexts.
///
/// librdkafka assigns only with a `group.id`: `group_id` is never joined
/// or committed, but the client asks for its coordinator, so on a cluster
/// that authorizes requests it must be a group the credential may
/// describe.
pub fn read_record_at(
    conn: &KafkaConnection,
    group_id: &str,
    topic: &str,
    partition: i32,
    offset: u64,
    timeout: Duration,
) -> Result<Record, KafkaError> {
    let scope = Scope::new(conn).topic(topic).group(group_id);
    let context = EventContext::default();
    let events = context.events();
    let consumer: EventConsumer = conn
        .client_config()
        .set("group.id", group_id)
        .set("enable.auto.commit", "false")
        .set("auto.offset.reset", "error")
        .create_with_context(context)
        .map_err(|e| KafkaError::Init(e.to_string()))?;
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, partition, Offset::Offset(offset as i64))
        .map_err(|e| KafkaError::Init(e.to_string()))?;
    consumer
        .assign(&tpl)
        .map_err(|e| KafkaError::Init(format!("assign: {e}")))?;
    let gone = || {
        KafkaError::Gone(format!(
            "the record at {topic}/{partition} offset {offset} is no longer in the topic \
             (retention or compaction removed it)"
        ))
    };
    let deadline = std::time::Instant::now() + timeout;
    while std::time::Instant::now() < deadline {
        match consumer.poll(Timeout::After(Duration::from_millis(200))) {
            Some(Ok(msg)) if msg.offset() == offset as i64 => return Ok(borrowed_to_record(&msg)),
            // The next record the partition still has: this one was compacted away.
            Some(Ok(msg)) if msg.offset() > offset as i64 => return Err(gone()),
            // A denial that reached the error callback alone, such as a
            // refused login, is not an event of the poll.
            Some(Ok(_)) | None => {
                if let Some(denied) = events.take_error(&scope) {
                    return Err(denied);
                }
            }
            Some(Err(e)) => {
                return Err(match e.rdkafka_error_code() {
                    Some(
                        RDKafkaErrorCode::AutoOffsetReset | RDKafkaErrorCode::OffsetOutOfRange,
                    ) => gone(),
                    // An error event can come before the denial that explains it
                    // (all brokers down, after a refused login): the events
                    // still queued say.
                    _ => scope.classify(e, |e| match serve_events(&consumer, &events) {
                        Some((denial, detail)) => scope.denied(denial, &detail),
                        None => KafkaError::Read(format!("reading offset {offset}: {e}")),
                    }),
                });
            }
        }
    }
    if let Some(denied) = events.take_error(&scope) {
        return Err(denied);
    }
    Err(KafkaError::Read(format!(
        "no record at {topic}/{partition} offset {offset} within {timeout:?}"
    )))
}

/// Fetch the low watermark for `(topic, partition)` against
/// `conn`: the earliest offset still retained by the broker.
/// Greater than zero on compacted or `delete-records`-trimmed
/// partitions. Sync call — wrap in spawn_blocking for async contexts.
pub fn fetch_low_watermark(
    conn: &KafkaConnection,
    topic: &str,
    partition: i32,
    timeout: Duration,
) -> Result<u64, KafkaError> {
    let (low, _high) = fetch_watermarks(conn, topic, partition, timeout)?;
    Ok(low)
}

/// Read the broker's `__consumer_offsets` entry for the
/// `(group_id, topic, partition)` tuple. `Ok(None)` is the
/// "no committed value yet" sentinel (a fresh group, or a group
/// that hasn't committed for this partition); a committed value that
/// is not a position is an error. Sync; wrap in
/// `spawn_blocking` for async contexts. Mirrors the `fetch_*_watermark`
/// pattern so the supervisor can read the per-mirror committed
/// offset at startup without instantiating a full `KafkaSource`.
pub fn fetch_committed_offset(
    conn: &KafkaConnection,
    group_id: &str,
    topic: &str,
    partition: i32,
    timeout: Duration,
) -> Result<Option<u64>, KafkaError> {
    let scope = Scope::new(conn).topic(topic).group(group_id);
    let context = EventContext::default();
    let events = context.events();
    let consumer: EventConsumer = conn
        .client_config()
        .set("group.id", group_id)
        .set("enable.auto.commit", "false")
        .create_with_context(context)
        .map_err(|e| KafkaError::Init(e.to_string()))?;
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition(topic, partition);
    // A group the credential may not read is not an answer to the offset
    // fetch: the broker refuses the lookup of the group's coordinator,
    // which librdkafka reports as an event, and the fetch waits for a
    // coordinator until its timeout.
    let filled = call_serving_events(
        &consumer,
        &events,
        &scope,
        timeout,
        |slice| consumer.committed_offsets(tpl.clone(), slice),
        |e| KafkaError::Init(format!("committed_offsets: {e}")),
    )?;
    let elem = filled.find_partition(topic, partition).ok_or_else(|| {
        KafkaError::Init(format!(
            "committed_offsets returned no entry for {topic}/{partition}"
        ))
    })?;
    // The broker answers an offset fetch of a topic the credential may not
    // describe with an error for the partition and no offset, which is not
    // "no commit".
    if let Err(e) = elem.error() {
        return Err(scope.classify(e, |e| {
            KafkaError::Init(format!("committed_offsets of {topic}/{partition}: {e}"))
        }));
    }
    committed_position(elem.offset(), group_id, topic, partition)
}

/// What the events recorded since the last poll say about a source that
/// has just received a record: a denial of anything but the login (a
/// login that was refused and has since worked is over) ends it.
fn after_record(events: &ClientEvents, scope: &Scope<'_>) -> Result<(), SourceError> {
    match events.take() {
        Some((denial, detail)) if denial != Denial::Authentication => {
            Err(SourceError::Denied(denial.message(scope, &detail)))
        }
        _ => Ok(()),
    }
}

/// A committed offset as a position: `Invalid` is librdkafka's "no
/// committed offset for this group" (`None`). Anything else that is not
/// a position (a logical offset, a negative number) is an error: reading
/// it as "no commit" would turn a returning deploy into a fresh one
/// (notify suppression from the high watermark).
fn committed_position(
    offset: Offset,
    group_id: &str,
    topic: &str,
    partition: i32,
) -> Result<Option<u64>, KafkaError> {
    match offset {
        Offset::Offset(n) if n >= 0 => Ok(Some(n as u64)),
        Offset::Invalid => Ok(None),
        other => Err(KafkaError::Init(format!(
            "group {group_id} has committed offset {other:?} for {topic}/{partition}, \
             which is not a position"
        ))),
    }
}

fn fetch_watermarks(
    conn: &KafkaConnection,
    topic: &str,
    partition: i32,
    timeout: Duration,
) -> Result<(u64, u64), KafkaError> {
    // No group.id: a group the credential has no grant for would be a
    // denied FindCoordinator on a cluster that authorizes requests.
    let context = EventContext::default();
    let events = context.events();
    let consumer: EventConsumer = conn
        .client_config()
        .set("enable.auto.commit", "false")
        .create_with_context(context)
        .map_err(|e| KafkaError::Init(e.to_string()))?;
    let (low, high) = call_serving_events(
        &consumer,
        &events,
        &Scope::new(conn).topic(topic),
        timeout,
        |slice| consumer.fetch_watermarks(topic, partition, slice),
        |e| KafkaError::Init(format!("fetch_watermarks: {e}")),
    )?;
    Ok((
        watermark(low, topic, partition)?,
        watermark(high, topic, partition)?,
    ))
}

/// A long-lived client for the high watermark of a partition, for callers
/// that ask often: the readiness poller asks every 2 s, and the Kafka sink
/// before every write.
///
/// [`fetch_high_watermark`] creates and destroys a librdkafka client per
/// call. Each create/destroy cycle leaves a few hundred bytes of heap
/// behind, so a caller on a clock grows without bound; this client is
/// created once and asked many times.
///
/// rdkafka sends librdkafka's log and error events to the client's main
/// queue (`log.queue=true`), and only a poll serves them. Nothing else
/// polls this client, so [`WatermarkClient::high_watermark`] drains the
/// queue, at most once per [`WATERMARK_CLIENT_DRAIN_EVERY`]; otherwise
/// the events of a broker that comes and goes would pile up for the
/// client's life. It has no `group.id`: it
/// never joins a group, and its events stay on the main queue it polls.
pub struct WatermarkClient {
    consumer: EventConsumer,
    events: Arc<ClientEvents>,
    connection: KafkaConnection,
    last_drain: std::sync::Mutex<Option<std::time::Instant>>,
}

/// How often a busy client drains its queue. A drain takes about
/// [`WATERMARK_CLIENT_DRAIN_POLL`], which the sink's write path pays at
/// most this often.
const WATERMARK_CLIENT_DRAIN_EVERY: Duration = Duration::from_secs(1);

/// One drain polls for at most this long per error event it meets.
/// rdkafka's poll serves log events until its timeout runs out and
/// returns early only with an error event, so a drain takes about this
/// long, plus the error events it logs.
const WATERMARK_CLIENT_DRAIN_POLL: Duration = Duration::from_millis(1);

/// A drain stops after this many error events; the rest wait for the
/// next call.
const WATERMARK_CLIENT_MAX_ERRORS_PER_DRAIN: usize = 100;

impl WatermarkClient {
    /// Creating the client does not connect: librdkafka connects in the
    /// background, and the first query waits for it.
    pub fn new(conn: &KafkaConnection) -> Result<Self, KafkaError> {
        let context = EventContext::default();
        let events = context.events();
        let consumer: EventConsumer = conn
            .client_config()
            .set("enable.auto.commit", "false")
            .create_with_context(context)
            .map_err(|e| KafkaError::Init(e.to_string()))?;
        Ok(Self {
            consumer,
            events,
            connection: conn.clone(),
            last_drain: std::sync::Mutex::new(None),
        })
    }

    /// The high watermark of `(topic, partition)`, asked of the broker on
    /// every call. Sync call: wrap in spawn_blocking for async contexts.
    pub fn high_watermark(
        &self,
        topic: &str,
        partition: i32,
        timeout: Duration,
    ) -> Result<u64, KafkaError> {
        self.drain_events_when_due();
        let (_low, high) = call_serving_events(
            &self.consumer,
            &self.events,
            &Scope::new(&self.connection).topic(topic),
            timeout,
            |slice| self.consumer.fetch_watermarks(topic, partition, slice),
            |e| KafkaError::Init(format!("fetch_watermarks: {e}")),
        )?;
        watermark(high, topic, partition)
    }

    fn drain_events_when_due(&self) {
        {
            let mut last = self.last_drain.lock().unwrap_or_else(|p| p.into_inner());
            if last.is_some_and(|t| t.elapsed() < WATERMARK_CLIENT_DRAIN_EVERY) {
                return;
            }
            *last = Some(std::time::Instant::now());
        }
        self.drain_events();
    }

    /// Serve the events librdkafka queued since the last call. rdkafka
    /// logs the log events and passes each error event back; those are
    /// logged at debug, since a failed query reports the same cause. A
    /// denial among them is not lost: the error callback keeps it for the
    /// next query that fails. The client assigns nothing, so no message
    /// can arrive.
    fn drain_events(&self) {
        for _ in 0..WATERMARK_CLIENT_MAX_ERRORS_PER_DRAIN {
            match self.consumer.poll(WATERMARK_CLIENT_DRAIN_POLL) {
                None => return,
                Some(Err(e)) => tracing::debug!(error = %e, "watermark client event"),
                Some(Ok(_)) => {}
            }
        }
    }
}

/// librdkafka reports an unknown watermark as -1; that is an error, not
/// offset 0 (which `.max(0)` used to make of it).
fn watermark(w: i64, topic: &str, partition: i32) -> Result<u64, KafkaError> {
    u64::try_from(w).map_err(|_| {
        KafkaError::Init(format!(
            "the broker reported watermark {w} for {topic}/{partition} (unknown)"
        ))
    })
}

#[derive(Debug, Clone)]
pub struct KafkaSourceConfig {
    pub connection: KafkaConnection,
    pub group_id: String,
    pub topic: String,
    pub partition: i32,
    pub poll_timeout: Duration,
}

impl KafkaSourceConfig {
    pub fn new(
        connection: impl Into<KafkaConnection>,
        group_id: impl Into<String>,
        topic: impl Into<String>,
        partition: i32,
    ) -> Self {
        Self {
            connection: connection.into(),
            group_id: group_id.into(),
            topic: topic.into(),
            partition,
            poll_timeout: DEFAULT_POLL_TIMEOUT,
        }
    }
}

pub struct KafkaSource {
    consumer: Arc<StreamConsumer<EventContext>>,
    events: Arc<ClientEvents>,
    connection: KafkaConnection,
    group_id: String,
    topic: String,
    partition: i32,
    poll_timeout: Duration,
    /// Monotonic guard on `commit_through`. Shared with any
    /// [`KafkaCommitHandle`] handed out via [`Self::commit_handle`]
    /// so the supervisor's periodic task and any direct trait-method
    /// caller observe the same "highest staged" value.
    last_stored_offset: Arc<AtomicU64>,
}

/// Consumer settings for the source. Offsets are committed through
/// [`KafkaCommitHandle`] only (`store_offsets` needs the auto-store
/// path off). `auto.offset.reset=error`: the loop always seeks to an
/// explicit position (the destination's next offset, or the low
/// watermark), and if that position is gone (retention deleted it
/// while the mirror was down or lagging) the source fails instead of
/// jumping to the earliest offset. Blob destinations accept offset
/// holes (compaction, transaction markers), so a silent jump would
/// otherwise look like a hole and lose the records in between
/// unnoticed. The legacy Java worker used `earliest`; it also failed
/// whenever the destination did not match, which a hole-tolerant
/// destination no longer does.
fn consumer_config(conn: &KafkaConnection, group_id: &str) -> ClientConfig {
    let mut cfg = conn.client_config();
    cfg.set("group.id", group_id)
        .set("enable.auto.commit", "false")
        .set("enable.auto.offset.store", "false")
        .set("auto.offset.reset", "error");
    cfg
}

impl KafkaSource {
    pub fn open(cfg: KafkaSourceConfig) -> Result<Self, KafkaError> {
        let context = EventContext::default();
        let events = context.events();
        let consumer: StreamConsumer<EventContext> =
            consumer_config(&cfg.connection, &cfg.group_id)
                .create_with_context(context)
                .map_err(|e| KafkaError::Init(e.to_string()))?;
        Ok(Self {
            consumer: Arc::new(consumer),
            events,
            connection: cfg.connection,
            group_id: cfg.group_id,
            topic: cfg.topic,
            partition: cfg.partition,
            poll_timeout: cfg.poll_timeout,
            last_stored_offset: Arc::new(AtomicU64::new(0)),
        })
    }

    /// What a denial of this source's requests is about.
    fn scope(&self) -> Scope<'_> {
        Scope::new(&self.connection)
            .topic(&self.topic)
            .group(&self.group_id)
    }

    /// Hand the supervisor's periodic commit task a shared handle
    /// that can stage offsets and flush them to the broker without
    /// owning the source. The handle shares the same in-memory
    /// `last_stored_offset` so the monotonicity guard on
    /// [`Source::commit_through`] applies regardless of which path
    /// stages the value.
    pub fn commit_handle(&self) -> KafkaCommitHandle {
        KafkaCommitHandle {
            consumer: Arc::clone(&self.consumer),
            topic: self.topic.clone(),
            partition: self.partition,
            last_stored_offset: Arc::clone(&self.last_stored_offset),
        }
    }
}

/// Shared commit-side handle on a [`KafkaSource`]. Holds an `Arc` of
/// the underlying `StreamConsumer` so the supervisor's periodic
/// commit task can stage and flush offsets while the run loop holds
/// the source's `&mut Source` and is busy in `recv()`.
///
/// Cloning this is cheap (one `Arc::clone` per shared field) and
/// safe; every clone observes the same monotonic guard.
#[derive(Clone)]
pub struct KafkaCommitHandle {
    consumer: Arc<StreamConsumer<EventContext>>,
    topic: String,
    partition: i32,
    last_stored_offset: Arc<AtomicU64>,
}

impl KafkaCommitHandle {
    /// `true` iff the underlying consumer's `assignment()` currently
    /// includes the handle's `(topic, partition)`. The supervisor's
    /// readiness poller uses this to detect assignment loss without
    /// owning the source.
    ///
    /// Synchronous; rdkafka's `assignment()` reads in-memory state
    /// rather than contacting the broker. Returns `Err` if rdkafka
    /// reports an error reading the assignment.
    pub fn current_assignment_includes(&self) -> Result<bool, SourceError> {
        let tpl = self
            .consumer
            .assignment()
            .map_err(|e| SourceError::Transport(format!("assignment: {e}")))?;
        // `find_partition` is `None` when the partition isn't in the
        // current assignment.
        Ok(tpl.find_partition(&self.topic, self.partition).is_some())
    }

    /// Stage `through` as the next offset to commit. Idempotent and
    /// monotonic: identical to [`Source::commit_through`] but takes
    /// `&self`, so the supervisor's periodic task can call it
    /// without owning the source.
    pub fn commit_through(&self, through: u64) -> Result<(), SourceError> {
        stage_offset(
            &self.consumer,
            &self.topic,
            self.partition,
            &self.last_stored_offset,
            through,
        )
    }

    /// Flush every staged offset to the broker. Uses
    /// `CommitMode::Async` so the call returns immediately; the
    /// actual write happens inside librdkafka's poll thread. The
    /// supervisor's periodic task calls this after `commit_through`
    /// and treats the return as best-effort.
    pub fn commit_pending(&self) -> Result<(), SourceError> {
        self.consumer
            .commit_consumer_state(CommitMode::Async)
            .map_err(|e| SourceError::Transport(format!("commit_consumer_state: {e}")))
    }

    /// Like [`Self::commit_pending`] but with `CommitMode::Sync`:
    /// returns only after the broker has acknowledged the commit.
    /// Used for the one final commit on graceful shutdown, where an
    /// async commit would race process exit and usually lose. Blocks
    /// the calling thread; call under `spawn_blocking` from async
    /// contexts.
    pub fn commit_pending_sync(&self) -> Result<(), SourceError> {
        self.consumer
            .commit_consumer_state(CommitMode::Sync)
            .map_err(|e| SourceError::Transport(format!("commit_consumer_state sync: {e}")))
    }
}

/// Stage `through` as the offset to commit for `(topic, partition)`,
/// guarded by `last_stored_offset` against rewinds. Shared between
/// [`Source::commit_through`] (called via `&mut KafkaSource`) and
/// [`KafkaCommitHandle::commit_through`] (called via `&self`).
fn stage_offset(
    consumer: &StreamConsumer<EventContext>,
    topic: &str,
    partition: i32,
    last_stored_offset: &AtomicU64,
    through: u64,
) -> Result<(), SourceError> {
    // CAS-loop monotonicity guard. `fetch_max` reads the current
    // value, computes the new value (max of current and `through`),
    // and stores it atomically. If `through` is not higher we no-op.
    let prev = last_stored_offset.fetch_max(through, Ordering::AcqRel);
    if through <= prev {
        return Ok(());
    }
    let mut tpl = TopicPartitionList::new();
    tpl.add_partition_offset(topic, partition, Offset::Offset(through as i64))
        .map_err(|e| SourceError::Transport(format!("tpl add: {e}")))?;
    consumer
        .store_offsets(&tpl)
        .map_err(|e| SourceError::Transport(format!("store_offsets: {e}")))?;
    Ok(())
}

#[async_trait]
impl Source for KafkaSource {
    async fn seek(&mut self, next_offset: u64) -> Result<(), SourceError> {
        let mut tpl = TopicPartitionList::new();
        tpl.add_partition_offset(
            &self.topic,
            self.partition,
            Offset::Offset(next_offset as i64),
        )
        .map_err(|e| SourceError::Transport(format!("tpl add: {e}")))?;
        self.consumer
            .assign(&tpl)
            .map_err(|e| SourceError::Transport(format!("assign: {e}")))?;
        // Explicit seek in case the broker had a different committed
        // offset cached for this group.
        self.consumer
            .seek(
                &self.topic,
                self.partition,
                Offset::Offset(next_offset as i64),
                Timeout::After(Duration::from_secs(5)),
            )
            .map_err(|e| SourceError::Transport(format!("seek: {e}")))?;
        Ok(())
    }

    async fn poll_one(&mut self) -> Result<Option<Record>, SourceError> {
        let scope = self.scope();
        match tokio::time::timeout(self.poll_timeout, self.consumer.recv()).await {
            Ok(Ok(borrowed)) => {
                // A denial that reached the error callback while records
                // flow is as final as one on an idle partition. A refused
                // login is over, as records arrive.
                after_record(&self.events, &scope)?;
                Ok(Some(borrowed_to_record(&borrowed)))
            }
            // `auto.offset.reset=error` reports a position the broker
            // no longer has as AutoOffsetReset. A missing ACL on the topic
            // or the group, or a refused login, is an error event of its
            // own: the mirror is denied for as long as it is not changed.
            Ok(Err(e)) => Err(match e.rdkafka_error_code() {
                Some(RDKafkaErrorCode::AutoOffsetReset | RDKafkaErrorCode::OffsetOutOfRange) => {
                    SourceError::PositionLost(e.to_string())
                }
                _ => match Denial::of_error(&e) {
                    Some(denial) => SourceError::Denied(denial.message(&scope, &e.to_string())),
                    // An error event can come before the denial that
                    // explains it (all brokers down, after a refused login).
                    None => match self.events.take_error(&scope) {
                        Some(denied) => source_error("poll", denied),
                        None => SourceError::Transport(e.to_string()),
                    },
                },
            }),
            // Nothing arrived. A denial that reached only the error
            // callback ends the idle wait too.
            Err(_elapsed) => match self.events.take_error(&scope) {
                Some(denied) => Err(source_error("poll", denied)),
                None => Ok(None),
            },
        }
    }

    async fn low_watermark(&mut self) -> Result<u64, SourceError> {
        // Issue a fresh `BaseConsumer`-backed watermark query via
        // `spawn_blocking`. Calling `fetch_watermarks` directly on
        // the `StreamConsumer` was unreliable in production: the
        // StreamConsumer's internal poll thread may not yet have
        // connected to the broker or fetched topic metadata by the
        // time bootstrap calls this, in which case librdkafka
        // returns Ok((0, 0)) (the "unknown" sentinel mapped to 0)
        // immediately. The mirror would then seek(0), the broker
        // would deliver its actual earliest offset (e.g. 461 on a
        // trimmed/compacted topic), and the bootstrap branch in
        // `mirror_core::run_mirror_with_heartbeat` would never
        // trigger because `0 < 0` is false.
        //
        // `fetch_low_watermark` matches the proven pattern used by
        // `KafkaSink::fetch_high_watermark` and the cache-readiness
        // gate in mirror-bin: a fresh `BaseConsumer` whose own
        // poll loop drives the metadata fetch synchronously inside
        // the call.
        let conn = self.connection.clone();
        let topic = self.topic.clone();
        let partition = self.partition;
        let low = tokio::task::spawn_blocking(move || {
            fetch_low_watermark(&conn, &topic, partition, DEFAULT_WATERMARK_TIMEOUT)
        })
        .await
        .map_err(|e| SourceError::Transport(format!("low_watermark join: {e}")))?
        .map_err(|e| source_error("fetch_low_watermark", e))?;
        Ok(low)
    }

    async fn high_watermark(&mut self) -> Result<u64, SourceError> {
        let conn = self.connection.clone();
        let topic = self.topic.clone();
        let partition = self.partition;
        let high = tokio::task::spawn_blocking(move || {
            fetch_high_watermark(&conn, &topic, partition, DEFAULT_WATERMARK_TIMEOUT)
        })
        .await
        .map_err(|e| SourceError::Transport(format!("high_watermark join: {e}")))?
        .map_err(|e| source_error("fetch_high_watermark", e))?;
        Ok(high)
    }

    async fn commit_through(&mut self, through: u64) -> Result<(), SourceError> {
        // Forwards into the shared helper so the trait path and the
        // `KafkaCommitHandle` path observe the same monotonic guard.
        // `store_offsets` is non-blocking in librdkafka (in-memory
        // stage), so no `spawn_blocking` here.
        stage_offset(
            &self.consumer,
            &self.topic,
            self.partition,
            &self.last_stored_offset,
            through,
        )
    }

    async fn fetch_committed_offset(&mut self) -> Result<Option<u64>, SourceError> {
        // Mirrors the `low_watermark` pattern: a fresh `BaseConsumer`
        // with the same `group.id` drives the metadata + offset
        // lookup inside a `spawn_blocking`. Delegates to the free
        // `fetch_committed_offset` helper so the supervisor's
        // startup path can read the value without instantiating a
        // full `KafkaSource`.
        let conn = self.connection.clone();
        let group_id = self.group_id.clone();
        let topic = self.topic.clone();
        let partition = self.partition;
        tokio::task::spawn_blocking(move || {
            fetch_committed_offset(
                &conn,
                &group_id,
                &topic,
                partition,
                DEFAULT_WATERMARK_TIMEOUT,
            )
            .map_err(|e| source_error("fetch_committed_offset", e))
        })
        .await
        .map_err(|e| SourceError::Transport(format!("committed join: {e}")))?
    }
}

/// A failed call of the source: a denial ends the mirror, anything else
/// is transport and can pass.
fn source_error(call: &str, e: KafkaError) -> SourceError {
    match e {
        KafkaError::Denied(message) => SourceError::Denied(message),
        e => SourceError::Transport(format!("{call}: {e}")),
    }
}

/// A failed call of the sink, as [`source_error`].
fn sink_error(call: &str, e: KafkaError) -> SinkError {
    match e {
        KafkaError::Denied(message) => SinkError::Denied(message),
        e => SinkError::Transport(format!("{call}: {e}")),
    }
}

fn borrowed_to_record(msg: &rdkafka::message::BorrowedMessage<'_>) -> Record {
    let headers = msg
        .headers()
        .map(|hs| {
            (0..hs.count())
                .map(|i| {
                    let h = hs.get(i);
                    Header {
                        key: h.key.to_string(),
                        value: h.value.map(|v| v.to_vec()),
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    let ts = msg.timestamp();
    let (timestamp_ms, timestamp_type) = match ts {
        rdkafka::Timestamp::CreateTime(ms) => (Some(ms), TimestampType::CreateTime),
        rdkafka::Timestamp::LogAppendTime(ms) => (Some(ms), TimestampType::LogAppendTime),
        rdkafka::Timestamp::NotAvailable => (None, TimestampType::NotAvailable),
    };
    Record {
        topic: msg.topic().to_string(),
        partition: msg.partition(),
        source_offset: msg.offset() as u64,
        timestamp_ms,
        timestamp_type,
        key: msg.key().map(|k| k.to_vec()),
        value: msg.payload().map(|v| v.to_vec()),
        headers,
    }
}

#[derive(Debug, Clone)]
pub struct KafkaSinkConfig {
    pub connection: KafkaConnection,
    pub topic: String,
    pub partition: i32,
    pub watermark_timeout: Duration,
    pub timestamp_mode: TimestampMode,
    /// Topic-schema gate for the record `key`. Defaults to
    /// [`ColumnType::Utf8`]. The sink validates each non-null payload
    /// before producing; non-UTF-8 input (under `Utf8`/`Json`/
    /// `JsonParseable`) or unparseable JSON (under `JsonParseable`)
    /// is a hard `Transport` error pointing at the offending source
    /// offset. `Bytes` skips the check.
    pub keys: ColumnType,
    /// Topic-schema gate for the record `value`. Same semantics as
    /// `keys`.
    pub values: ColumnType,
}

/// Which timestamp the destination record ends up with.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TimestampMode {
    /// Pass `record.timestamp_ms` to `FutureRecord::timestamp(...)`.
    /// Destination stores it as CreateTime.
    #[default]
    Source,
    /// Don't call `.timestamp(...)`; destination broker stamps on
    /// receipt (CreateTime = send-time, or LogAppendTime if the
    /// destination topic is configured that way).
    Destination,
}

impl KafkaSinkConfig {
    pub fn new(
        connection: impl Into<KafkaConnection>,
        topic: impl Into<String>,
        partition: i32,
    ) -> Self {
        Self {
            connection: connection.into(),
            topic: topic.into(),
            partition,
            watermark_timeout: DEFAULT_WATERMARK_TIMEOUT,
            timestamp_mode: TimestampMode::Source,
            keys: ColumnType::default(),
            values: ColumnType::default(),
        }
    }
}

/// Producer settings for the Kafka destination. The high-watermark gate
/// before each produce is the only retry: a produce that fails, or whose
/// ack is lost, ends the mirror, and the restart re-reads the
/// destination's high watermark, so a record that did land is not
/// produced again and one that did not is produced once. librdkafka's own
/// retries sit beneath the gate and cannot see it: a lost ack plus a
/// retry writes the record twice, and the restart then skips the next
/// source record. So `message.send.max.retries=0`.
/// `acks=all`, idempotence off and one request in flight are the legacy
/// Java worker's settings (MirrorProducer.java): the deployment that this
/// replaces chose them, and the gate makes ordering explicit.
fn producer_config(conn: &KafkaConnection) -> ClientConfig {
    let mut cfg = conn.client_config();
    cfg.set("acks", "all")
        .set("enable.idempotence", "false")
        .set("max.in.flight.requests.per.connection", "1")
        .set("message.send.max.retries", "0");
    cfg
}

pub struct KafkaSink {
    producer: FutureProducer<EventContext>,
    events: Arc<ClientEvents>,
    connection: KafkaConnection,
    watermark_client: Arc<WatermarkClient>,
    topic: String,
    partition: i32,
    watermark_timeout: Duration,
    timestamp_mode: TimestampMode,
    keys: ColumnType,
    values: ColumnType,
    /// Optional observer fired after every successful produce. Wired
    /// in by the supervisor via [`Sink::set_write_observer`]; default
    /// `None` so production code unaware of ack tracking keeps the
    /// existing single-write behaviour.
    write_observer: Option<Arc<dyn WriteObserver>>,
}

impl KafkaSink {
    pub fn open(cfg: KafkaSinkConfig) -> Result<Self, KafkaError> {
        let context = EventContext::default();
        let events = context.events();
        let producer: FutureProducer<EventContext> = producer_config(&cfg.connection)
            .create_with_context(context)
            .map_err(|e| KafkaError::Init(e.to_string()))?;
        let watermark_client = WatermarkClient::new(&cfg.connection)?;
        Ok(Self {
            producer,
            events,
            connection: cfg.connection,
            watermark_client: Arc::new(watermark_client),
            topic: cfg.topic,
            partition: cfg.partition,
            watermark_timeout: cfg.watermark_timeout,
            timestamp_mode: cfg.timestamp_mode,
            keys: cfg.keys,
            values: cfg.values,
            write_observer: None,
        })
    }

    async fn fetch_high_watermark(&self) -> Result<u64, SinkError> {
        let client = Arc::clone(&self.watermark_client);
        let topic = self.topic.clone();
        let partition = self.partition;
        let timeout = self.watermark_timeout;
        tokio::task::spawn_blocking(move || client.high_watermark(&topic, partition, timeout))
            .await
            .map_err(|e| SinkError::Transport(format!("join: {e}")))?
            .map_err(|e| sink_error("destination high watermark", e))
    }

    /// What a denial of this sink's requests is about.
    fn scope(&self) -> Scope<'_> {
        Scope::new(&self.connection).topic(&self.topic)
    }
}

#[async_trait]
impl Sink for KafkaSink {
    async fn next_expected_offset(&mut self) -> Result<u64, SinkError> {
        self.fetch_high_watermark().await
    }

    async fn write(&mut self, record: Record) -> Result<(), SinkError> {
        // Schema gate: enforce the declared column-type contract
        // before producing. Bytes skips, Utf8/Json check UTF-8,
        // JsonParseable also checks `serde_json::from_slice`.
        self.keys
            .validate("key", record.source_offset, record.key.as_deref())
            .map_err(SinkError::Transport)?;
        self.values
            .validate("value", record.source_offset, record.value.as_deref())
            .map_err(SinkError::Transport)?;

        // Gate: destination must still be at exactly source_offset.
        let current = self.fetch_high_watermark().await?;
        if current != record.source_offset {
            return Err(SinkError::UnexpectedPosition {
                expected: record.source_offset,
                actual: current,
            });
        }

        let key = record.key.as_deref();
        let value = record.value.as_deref();
        let mut fr: FutureRecord<'_, [u8], [u8]> =
            FutureRecord::to(&self.topic).partition(self.partition);
        if let Some(k) = key {
            fr = fr.key(k);
        }
        if let Some(v) = value {
            fr = fr.payload(v);
        }
        // Timestamp policy: Source preserves the source's timestamp_ms
        // by passing it to FutureRecord (destination stores it as
        // CreateTime). Destination omits the call so the broker stamps
        // it on receipt.
        if self.timestamp_mode == TimestampMode::Source {
            if let Some(ts) = record.timestamp_ms {
                fr = fr.timestamp(ts);
            }
        }
        let owned_headers = build_headers(&record.headers);
        if !record.headers.is_empty() {
            fr = fr.headers(owned_headers);
        }

        let delivery = self
            .producer
            .send(fr, Timeout::Never)
            .await
            .map_err(|(e, _msg)| {
                // A refused topic is the delivery error; a refused login
                // leaves the message timing out, and only the error
                // callback says why.
                let scope = self.scope();
                match Denial::of_error(&e) {
                    Some(denial) => SinkError::Denied(denial.message(&scope, &e.to_string())),
                    None => match self.events.take_error(&scope) {
                        Some(denied) => sink_error("produce", denied),
                        None => SinkError::Transport(e.to_string()),
                    },
                }
            })?;

        // The credential works: a denial recorded earlier, while the
        // broker's ACLs or credentials were not all in place, is over.
        self.events.take();
        if (delivery.offset as u64) != record.source_offset {
            return Err(SinkError::Transport(format!(
                "produced offset {} != source offset {}",
                delivery.offset, record.source_offset
            )));
        }
        // acks=all means the message is replicated and committed on
        // the destination by the time `send()` returns. The next
        // source offset the destination will accept is
        // `delivery.offset + 1`, which equals the destination's high
        // watermark — i.e. the verified-durable boundary.
        let (topic, partition, mirror) = mirror_core::current_labels();
        metrics::gauge!(
            "mirror_v3_destination_offset_verified",
            "topic" => topic,
            "partition" => partition,
            "mirror" => mirror,
        )
        .set((delivery.offset as u64 + 1) as f64);
        // Per-write ack signal. The supervisor's installed observer
        // bumps the per-destination ack tracker; the source-side
        // commit task then advances the broker-committed offset up
        // to the AND of every destination's ack and any notify ack.
        if let Some(obs) = self.write_observer.as_ref() {
            obs.on_written(record.source_offset);
        }
        Ok(())
    }

    fn set_write_observer(&mut self, observer: Arc<dyn WriteObserver>) {
        self.write_observer = Some(observer);
    }
}

fn build_headers(headers: &[Header]) -> OwnedHeaders {
    let mut out = OwnedHeaders::new_with_capacity(headers.len());
    for h in headers {
        out = out.insert(RdHeader {
            key: &h.key,
            value: h.value.as_deref(),
        });
    }
    out
}

#[derive(Debug, thiserror::Error)]
pub enum KafkaError {
    #[error("kafka client init: {0}")]
    Init(String),
    /// A read that failed or timed out; trying again can succeed.
    #[error("kafka read: {0}")]
    Read(String),
    /// What was to be read is no longer in the topic.
    #[error("kafka read: {0}")]
    Gone(String),
    /// The broker refused the credential, or a request made with it: a
    /// wrong password, or a missing ACL on a topic, a group or the
    /// cluster. The message names what, and the cluster. Trying again
    /// repeats it.
    #[error("kafka denied: {0}")]
    Denied(String),
}

#[cfg(test)]
mod tests {
    use rdkafka::config::ClientConfig;

    /// What the events say of a source that has just received a record:
    /// a refused group or topic ends it, a login that was refused and has
    /// worked since does not, and a transient error was never recorded.
    #[test]
    fn a_record_after_a_denial_is_a_denial_except_for_a_login() {
        use super::after_record;
        use crate::denial::{ClientEvents, Denial, Scope};
        let conn = crate::KafkaConnection::new("kafka:9092");
        let scope = Scope::new(&conn).topic("ops").group("mirror-ops");
        let events = ClientEvents::default();
        assert!(after_record(&events, &scope).is_ok());
        events.note(Denial::Authentication, "refused at the start");
        assert!(after_record(&events, &scope).is_ok());
        assert!(events.take().is_none(), "the login's denial is taken");
        events.note(Denial::Group, "Group authorization failed");
        let err = after_record(&events, &scope).expect_err("a refused group");
        assert!(
            matches!(&err, mirror_core::SourceError::Denied(m)
                if m.contains("consumer group mirror-ops on kafka:9092")),
            "{err:?}"
        );
        assert!(!err.is_transient());
        assert!(after_record(&events, &scope).is_ok(), "taken once");
    }

    /// A refusal ends the mirror, whichever side it is on; the rest of
    /// what a call can fail with passes, and is retried.
    #[test]
    fn a_denied_call_is_not_transport_and_the_rest_is() {
        use super::{sink_error, source_error, KafkaError};
        let denied = || KafkaError::Denied("topic ops on k:9092".into());
        let source = source_error("fetch_high_watermark", denied());
        assert!(
            matches!(&source, mirror_core::SourceError::Denied(m) if m == "topic ops on k:9092"),
            "{source:?}"
        );
        assert!(!source.is_transient());
        let sink = sink_error("destination high watermark", denied());
        assert!(
            matches!(&sink, mirror_core::SinkError::Denied(m) if m == "topic ops on k:9092"),
            "{sink:?}"
        );
        assert!(!sink.is_transient());
        for passing in [
            KafkaError::Init("fetch_watermarks: AllBrokersDown".into()),
            KafkaError::Read("timed out".into()),
        ] {
            let source = source_error("fetch_low_watermark", passing);
            assert!(source.is_transient(), "{source:?}");
        }
        let sink = sink_error("destination high watermark", KafkaError::Read("t".into()));
        assert!(sink.is_transient(), "{sink:?}");
    }

    /// The user is named, and the password never.
    #[test]
    fn a_connection_describes_itself_without_its_password() {
        let plain = super::KafkaConnection::new("k:9092");
        assert_eq!(plain.describe(), "k:9092");
        let secured = plain.with_properties([
            ("sasl.username".to_string(), "u".to_string()),
            ("sasl.password".to_string(), "p4ssw0rd".to_string()),
        ]);
        assert_eq!(secured.describe(), "k:9092 (user u)");
    }

    #[test]
    fn a_committed_offset_is_a_position_or_no_commit() {
        use rdkafka::topic_partition_list::Offset;
        let pos = |o| super::committed_position(o, "g", "ops", 0);
        assert_eq!(pos(Offset::Offset(42)).unwrap(), Some(42));
        assert_eq!(pos(Offset::Offset(0)).unwrap(), Some(0));
        assert_eq!(pos(Offset::Invalid).unwrap(), None);
        for odd in [
            Offset::Offset(-5),
            Offset::End,
            Offset::Beginning,
            Offset::Stored,
        ] {
            let err = pos(odd).expect_err("not a position");
            assert!(
                err.to_string().contains("group g has committed offset"),
                "{err}"
            );
        }
    }

    #[test]
    fn source_fails_on_a_lost_position_instead_of_jumping() {
        let native = super::consumer_config(&"localhost:9092".into(), "g")
            .create_native_config()
            .expect("native config");
        assert_eq!(native.get("auto.offset.reset").unwrap(), "error");
        assert_eq!(native.get("enable.auto.commit").unwrap(), "false");
    }

    #[test]
    fn producer_never_retries_beneath_the_gate() {
        let native = super::producer_config(&"localhost:9092".into())
            .create_native_config()
            .expect("native config");
        let get = |k: &str| native.get(k).expect(k);
        assert_eq!(get("message.send.max.retries"), "0");
        assert_eq!(get("enable.idempotence"), "false");
        assert_eq!(get("acks"), "-1", "acks=all");
        assert_eq!(get("max.in.flight.requests.per.connection"), "1");
    }

    /// A broker out of reach queues error events in the watermark client.
    /// They must reach the queue the client drains: nobody else polls
    /// it, and a queue that is never served grows for as long as the
    /// broker stays away. A query that fails serves them too, for a
    /// denial among them.
    #[test]
    fn the_watermark_client_drains_the_events_of_a_failed_query() {
        use rdkafka::consumer::Consumer;
        let queued = |client: &super::WatermarkClient| unsafe {
            use rdkafka::bindings as rd;
            let queue = rd::rd_kafka_queue_get_main(client.consumer.client().native_ptr());
            let n = rd::rd_kafka_queue_length(queue);
            rd::rd_kafka_queue_destroy(queue);
            n
        };
        // Port 1 on loopback refuses connections.
        let client = super::WatermarkClient::new(&"127.0.0.1:1".into()).expect("client");
        // A query that no one serves the events of: the queue has them.
        client
            .consumer
            .fetch_watermarks("t", 0, std::time::Duration::from_millis(500))
            .expect_err("no broker listens on 127.0.0.1:1");
        assert!(
            queued(&client) > 0,
            "the refused connections queued no event"
        );
        client.drain_events();
        assert_eq!(queued(&client), 0, "the drain left events in the queue");
        // The client's own query serves the events of its failure, to look
        // for a denial among them.
        let err = client
            .high_watermark("t", 0, std::time::Duration::from_millis(500))
            .expect_err("no broker listens on 127.0.0.1:1");
        assert!(err.to_string().contains("fetch_watermarks"), "{err}");
        assert!(
            !matches!(err, super::KafkaError::Denied(_)),
            "a refused connection is not a denial: {err}"
        );
        assert_eq!(queued(&client), 0, "the failed query left events queued");
    }

    /// A cluster where every client authenticates with SCRAM over TLS
    /// needs librdkafka built with OpenSSL: without it, librdkafka
    /// refuses `security.protocol=SASL_SSL` and `sasl.mechanism=SCRAM-*`.
    #[test]
    fn librdkafka_has_tls_and_scram() {
        let features = ClientConfig::new()
            .create_native_config()
            .expect("native config")
            .get("builtin.features")
            .expect("builtin.features");
        let features: Vec<&str> = features.split(',').collect();
        for feature in ["ssl", "sasl_scram", "sasl_plain"] {
            assert!(
                features.contains(&feature),
                "librdkafka lacks {feature}: builtin.features = {features:?}"
            );
        }
        let pem = "-----BEGIN CERTIFICATE-----\nnot a certificate\n-----END CERTIFICATE-----\n";
        let conn = super::KafkaConnection::new("localhost:9095").with_properties(
            [
                ("security.protocol", "SASL_SSL"),
                ("sasl.mechanism", "SCRAM-SHA-512"),
                ("sasl.username", "u"),
                ("sasl.password", "p"),
            ]
            .map(|(k, v)| (k.to_string(), v.to_string())),
        );
        super::consumer_config(&conn, "g")
            .create_native_config()
            .expect("librdkafka accepts SASL_SSL with SCRAM-SHA-512");
        // A CA that is not PEM is refused when the client is created.
        let bad_ca = conn.with_properties([("ssl.ca.pem".to_string(), pem.to_string())]);
        let err = super::producer_config(&bad_ca)
            .create::<rdkafka::producer::BaseProducer>()
            .err()
            .expect("a CA that is not a certificate is refused");
        assert!(err.to_string().contains("ssl.ca.pem"), "{err}");
    }

    /// The connection's properties reach every client, the client's own
    /// fixed properties win over them, and `Debug` hides the secrets.
    #[test]
    fn connection_properties_reach_the_clients_and_secrets_stay_hidden() {
        let conn = super::KafkaConnection::new("b:9095").with_properties(
            [
                ("security.protocol", "SASL_PLAINTEXT"),
                ("sasl.mechanism", "SCRAM-SHA-512"),
                ("sasl.username", "ns.access"),
                ("sasl.password", "hunter2"),
                ("client.rack", "zone-a"),
                ("acks", "1"),
            ]
            .map(|(k, v)| (k.to_string(), v.to_string())),
        );
        let consumer = super::consumer_config(&conn, "g")
            .create_native_config()
            .expect("native config");
        assert_eq!(consumer.get("bootstrap.servers").unwrap(), "b:9095");
        assert_eq!(consumer.get("security.protocol").unwrap(), "sasl_plaintext");
        assert_eq!(consumer.get("sasl.username").unwrap(), "ns.access");
        assert_eq!(consumer.get("client.rack").unwrap(), "zone-a");
        assert_eq!(consumer.get("auto.offset.reset").unwrap(), "error");
        let producer = super::producer_config(&conn)
            .create_native_config()
            .expect("native config");
        assert_eq!(producer.get("sasl.mechanisms").unwrap(), "SCRAM-SHA-512");
        assert_eq!(
            producer.get("acks").unwrap(),
            "-1",
            "the producer's own acks"
        );

        let debug = format!("{conn:?}");
        assert!(!debug.contains("hunter2"), "{debug}");
        assert!(debug.contains("sasl.password"), "{debug}");
        assert!(debug.contains("ns.access"), "{debug}");

        // Every secret property, and the CA, by name only.
        let secrets = conn.with_properties(
            super::SECRET_PROPERTIES
                .iter()
                .map(|k| (k.to_string(), format!("secret-of-{k}")))
                .chain([(
                    "ssl.ca.pem".to_string(),
                    "-----BEGIN CERTIFICATE-----".to_string(),
                )]),
        );
        let debug = format!("{secrets:?}");
        for k in super::SECRET_PROPERTIES {
            assert!(debug.contains(k), "{k} missing: {debug}");
        }
        assert!(!debug.contains("secret-of-"), "{debug}");
        assert!(!debug.contains("BEGIN CERTIFICATE"), "{debug}");
        assert!(debug.contains("\"ssl.ca.pem\", \"<pem>\""), "{debug}");
        // Each secret property, and the password set above.
        assert_eq!(
            debug.matches("<redacted>").count(),
            super::SECRET_PROPERTIES.len() + 1,
            "{debug}"
        );
    }

    /// Producers on the topics we mirror compress batches with gzip or
    /// zstd (Java and Quarkus defaults). A librdkafka built without
    /// them fails every fetch of such a batch with "Not implemented",
    /// and the mirror crash-loops on the same batch.
    #[test]
    fn librdkafka_decompresses_gzip_and_zstd() {
        let features = ClientConfig::new()
            .create_native_config()
            .expect("native config")
            .get("builtin.features")
            .expect("builtin.features");
        let features: Vec<&str> = features.split(',').collect();
        for codec in ["gzip", "zstd", "snappy", "lz4"] {
            assert!(
                features.contains(&codec),
                "librdkafka lacks {codec}: builtin.features = {features:?}"
            );
        }
    }
}
