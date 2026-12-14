//! Configuration model for mirror-v3.
//!
//! Stable surface:
//! - [`Config`] is the root type; see [`load_from_str`] / [`load_from_path`].
//! - [`schema`] returns the JSON Schema for [`Config`], committed to
//!   `schemas/mirror-v3.config.schema.json` in the repo and gated in CI.
//!
//! ## Shape
//!
//! - Each [`Mirror`] declares one source `(topic, partition)` and a
//!   non-empty list of [`Destination`]s. A mirror with more than one
//!   destination fans the single source consumer through a tee
//!   ([`mirror_core::TeeSink`]) with per-sink heads, so divergent
//!   buffer/flush cadences and heterogeneous-state restart stay
//!   correct.
//! - Per-mirror encoding settings (`format`, `compression`, `keys`,
//!   `values`, `compaction`, `flush`, `timestamp-mode`,
//!   `http-access`) apply to every blob-shaped destination in the
//!   mirror's tee. Kafka destinations ignore the blob-only settings
//!   and honour `timestamp-mode` only. A process that needs two
//!   destinations with different encoding profiles writes them as
//!   two separate mirrors (each its own tee).
//! - Destinations carry only the transport identity: where bytes
//!   land. Per-destination `name` is optional (defaults to
//!   `mirror.name`) and becomes the on-disk / S3-prefix subdirectory.
//!   Kafka destinations also accept an optional `topic` (defaults to
//!   `mirror.topic`, i.e. same-topic-name mirroring).

use std::path::{Path, PathBuf};

use schemars::{schema_for, JsonSchema, Schema};
use serde::{Deserialize, Serialize};

pub mod envsubst;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct Config {
    /// One mirror per (source topic, partition). Every mirror runs
    /// in its own task; failures terminate the whole process.
    pub mirrors: Vec<Mirror>,
}

// Parsed once per process and held by reference: the S3 variant's size
// costs nothing worth a Box in every match.
#[allow(clippy::large_enum_variant)]
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "type", rename_all = "kebab-case", deny_unknown_fields)]
pub enum Destination {
    Kafka(KafkaDestination),
    Filesystem(FilesystemDestination),
    S3(S3Destination),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct KafkaDestination {
    /// Identifier for this destination (used in logs / metrics labels
    /// and as a tie-breaker when a mirror has multiple destinations).
    /// Defaults to the enclosing mirror's `name`; required to be set
    /// explicitly when a mirror has more than one destination
    /// (otherwise two destinations would share the same identifier).
    #[serde(default)]
    pub name: Option<String>,
    /// `bootstrap.servers` for the destination cluster.
    pub bootstrap_servers: String,
    /// How the producer authenticates and encrypts. Omitted: `PLAINTEXT`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub security: Option<KafkaSecurity>,
    /// Destination topic name. Defaults to the enclosing mirror's
    /// `topic` (i.e. same-name mirroring to a different broker).
    /// Override when the destination topic is named differently from
    /// the source.
    #[serde(default)]
    pub topic: Option<String>,
    /// Whether this destination gates the mirror's readiness. When
    /// `true` (default), the supervisor reports
    /// `MirrorStatus::DestinationLagging` if this destination falls
    /// behind the source by more than the configured tolerance,
    /// and the structured `/q/health/ready` body names the
    /// destination by `name`. Set `false` for best-effort secondary
    /// destinations (observability replicas, archival sync) that
    /// should not flip the mirror's status.
    #[serde(default = "default_true")]
    pub affects_readiness: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct FilesystemDestination {
    /// Identifier for this destination; see [`KafkaDestination::name`].
    /// Also the subdirectory under `root` where this destination's
    /// files land: `<root>/<name>/<partition>/`.
    #[serde(default)]
    pub name: Option<String>,
    /// Absolute path to the destination root directory.
    pub root: PathBuf,
    /// How long records are kept; see [`Retention`].
    #[serde(default)]
    pub retention: Option<Retention>,
    /// See [`KafkaDestination::affects_readiness`].
    #[serde(default = "default_true")]
    pub affects_readiness: bool,
}

/// How long a blob destination keeps records, enforced by
/// `mirror-v3 trim` (run on a schedule), not by the mirror: trim moves
/// the chain's floor past every object whose records, and the records
/// of every object before it, are older than `max-age-days` (by record
/// timestamp), and deletes the objects below the floor. Append mode
/// only.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct Retention {
    /// Age in days (of 86400 seconds) past which a record is deleted.
    pub max_age_days: u32,
    /// S3 only: the mirror writes each new object with a COMPLIANCE
    /// retention lock, in the PUT that creates it, until its newest
    /// record timestamp plus this many days (its write time when its
    /// record times cannot be trusted), so that nobody, the writer and
    /// trim included, can delete or overwrite it before then. At most
    /// `max-age-days`: the lock must lapse before trim deletes. The
    /// bucket must have object lock enabled; `run` refuses to start on
    /// one without.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lock_days: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct S3Destination {
    /// Identifier for this destination; see [`KafkaDestination::name`].
    /// Also the subdirectory of the object key prefix where this
    /// destination's objects land:
    /// `<prefix?>/<name>/<partition>/<file>`.
    #[serde(default)]
    pub name: Option<String>,
    /// S3 endpoint URL. Required for non-AWS S3 (e.g. VersityGW);
    /// omit for AWS regional endpoints.
    #[serde(default)]
    pub endpoint: Option<String>,
    pub region: String,
    pub bucket: String,
    /// Key prefix prepended to all written object keys.
    #[serde(default)]
    pub prefix: Option<String>,
    /// The identities the destination uses, named by the environment
    /// variables that hold their keys (keys never go in the config).
    pub credentials: S3Credentials,
    /// Required, so that clear-text blobs are a written decision:
    /// `none`, or the Parquet key layout of the observability
    /// compactor (`keys-dir`, `key-id`).
    pub encryption: Encryption,
    /// How long records are kept; see [`Retention`]. Needs
    /// `credentials.trim`.
    #[serde(default)]
    pub retention: Option<Retention>,
    /// See [`KafkaDestination::affects_readiness`].
    #[serde(default = "default_true")]
    pub affects_readiness: bool,
}

/// An S3 destination's encryption: `encryption: none`, or
/// `encryption: { keys-dir: /keys, key-id: k1 }`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum Encryption {
    None(EncryptionNone),
    ParquetKeys(ParquetKeys),
}

/// The literal `none`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum EncryptionNone {
    None,
}

/// Parquet modular encryption with keys in the observability
/// compactor's layout: `keys-dir` holds one file per key (the file name
/// is the key id, the content the base64 of 32 bytes), and new blobs
/// are encrypted with `key-id`. A blob is read with the key whose id
/// its name carries (`<from>-<to>.k-<id>.parquet`), so a rotation adds
/// the new key's file and then changes `key-id`; old keys stay while
/// blobs need them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct ParquetKeys {
    pub keys_dir: PathBuf,
    pub key_id: String,
}

/// The identities, as a least-privilege bucket setup has them: `write`
/// may only PutObject; `read` lists the prefix (resume position, drift
/// check) and, in compaction mode, reads the latest snapshot; `trim`,
/// used by `mirror-v3 trim` only, lists, HEADs (record times are object
/// metadata, so it needs no Parquet key), puts floor markers and
/// deletes. They may name the same variables where one key does more.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct S3Credentials {
    pub write: S3Key,
    pub read: S3Key,
    #[serde(default)]
    pub trim: Option<S3Key>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct S3Key {
    /// Name of the environment variable holding the access key id.
    pub access_key_id_env: String,
    /// Name of the environment variable holding the secret access key.
    pub secret_access_key_env: String,
}

fn default_true() -> bool {
    true
}

impl Destination {
    /// A blob destination's retention.
    pub fn retention(&self) -> Option<&Retention> {
        match self {
            Destination::Kafka(_) => None,
            Destination::Filesystem(fs) => fs.retention.as_ref(),
            Destination::S3(s3) => s3.retention.as_ref(),
        }
    }

    /// Effective identifier for this destination, falling back to
    /// the enclosing mirror's `name` when none was set in YAML.
    pub fn effective_name(&self, mirror_name: &str) -> String {
        match self {
            Destination::Kafka(k) => k.name.clone().unwrap_or_else(|| mirror_name.to_string()),
            Destination::Filesystem(fs) => {
                fs.name.clone().unwrap_or_else(|| mirror_name.to_string())
            }
            Destination::S3(s3) => s3.name.clone().unwrap_or_else(|| mirror_name.to_string()),
        }
    }

    /// True when this destination type buffers in memory between
    /// flushes (filesystem, S3) and therefore needs `flush:` /
    /// `format:` / `compression:` settings on the mirror. False for
    /// Kafka destinations, which commit per-record.
    pub fn is_blob(&self) -> bool {
        !matches!(self, Destination::Kafka(_))
    }

    /// Whether this destination's progress gates the mirror's
    /// readiness status. When false, the supervisor still tracks
    /// `flushed_through` for observability but skips the destination
    /// when computing `MirrorStatus::DestinationLagging`.
    pub fn affects_readiness(&self) -> bool {
        match self {
            Destination::Kafka(k) => k.affects_readiness,
            Destination::Filesystem(fs) => fs.affects_readiness,
            Destination::S3(s3) => s3.affects_readiness,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct Mirror {
    /// Identifier for the mirror. Also the default `name` for each
    /// destination in this mirror (operators only need to set
    /// per-destination `name` explicitly when a mirror has more than
    /// one destination). Must be unique across mirrors in the same
    /// process.
    pub name: String,

    pub source: KafkaSource,

    /// Source Kafka topic name.
    pub topic: String,

    /// Source Kafka partition. Required, no default.
    pub partition: u32,

    /// Destinations this mirror fans into. Required; non-empty. With
    /// more than one entry, a [`mirror_core::TeeSink`] sits between
    /// the source consumer and the sinks, preserving each inner
    /// sink's end-offset gate under divergent buffering and
    /// heterogeneous-state restart.
    pub destinations: Vec<Destination>,

    /// Envelope format for written files. Required (defaults to
    /// `parquet`) when any destination is filesystem/s3; ignored by
    /// Kafka destinations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub format: Option<DestinationFormat>,

    /// Parquet compression. Only meaningful when `format = parquet`.
    /// Defaults to `zstd-1`. Ignored by Kafka destinations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compression: Option<ParquetCompression>,

    /// Topic schema for the record `key`. Defaults to `{ type: utf8 }`.
    /// For Kafka destinations this is purely a validation contract
    /// (the record passes through unchanged); for filesystem/s3 +
    /// parquet it also selects the column encoding. See [`ColumnType`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub keys: Option<ColumnConfig>,

    /// Topic schema for the record `value`. Same semantics as `keys`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub values: Option<ColumnConfig>,

    /// Optional log-compaction mode. When `log`, each Parquet file
    /// is a full materialised snapshot of the latest value per key.
    /// Requires `format = parquet`. Forbidden when *every*
    /// destination is Kafka.
    #[serde(default)]
    pub compaction: Option<Compaction>,

    /// Flush triggers for blob destinations. Required when any
    /// destination is filesystem/s3; forbidden when every destination
    /// is Kafka (which never buffers).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub flush: Option<FlushTriggers>,

    /// Which timestamp lands on Kafka destination records. Defaults
    /// to `source`. Forbidden when no destination is Kafka.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp_mode: Option<TimestampMode>,

    /// Opt-in HTTP read access for this mirror's materialized view.
    /// Requires at least one filesystem/s3 destination (the cache
    /// bootstraps from durable destination state). Multiple mirrors
    /// with the same `api` are unioned into a single keyspace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_access: Option<HttpAccess>,

    /// Whether mirror-v3 should actually spawn this mirror at
    /// startup. Defaults to `true`. Plain YAML boolean only -
    /// `true` / `false` (and the YAML-1.2 case variants
    /// `True`/`False`/`TRUE`/`FALSE`). The YAML-1.1 truthy/falsy
    /// strings (`yes`/`no`/`on`/`off`) are deliberately NOT
    /// accepted; operators who want to flip a mirror via env
    /// interpolation should write the env value as `true` or
    /// `false`:
    ///
    /// ```yaml
    /// - name: requests
    ///   enabled: ${REQUESTS_ENABLED:-false}
    ///   ...
    /// ```
    ///
    /// Disabled mirrors are validated the same as enabled ones (so
    /// flipping `false` → `true` won't surface latent config bugs)
    /// but are not spawned, do not register with the cache-v1
    /// readiness gate, and do not contribute to source-broker reads.
    /// If *every* mirror in a process is disabled, startup fails
    /// loudly so a misconfigured deployment doesn't silently idle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,

    /// Opt-in outbound webhook notify. Closes the legacy
    /// `Yolean/kafka-keyvalue` (kkv) "onupdate" gap: when a record
    /// lands in the mirror's view, POST to one or more downstream
    /// services so their in-process caches can invalidate and
    /// re-fetch via `/cache/v1/raw/<key>`.
    ///
    /// Today the only `api` variant is `kkv-v1`, which matches the
    /// legacy kkv wire contract byte-for-byte so the upstream
    /// `@yolean/kafka-keyvalue` Node client works unmodified.
    ///
    /// See `WEBHOOKS.md` at the repo root for the full design,
    /// trigger modes, outcome matrix, and DNS-A fan-out semantics.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notify: Option<Notify>,
}

impl Mirror {
    /// Whether this mirror is enabled (default `true` when the
    /// `enabled` field is omitted in YAML).
    pub fn is_enabled(&self) -> bool {
        self.enabled.unwrap_or(true)
    }

    /// The consumer group this mirror commits its progress to:
    /// `source.group-id`, or `mirror-v3-<name>` when it is absent or
    /// empty (an env variable interpolated to nothing leaves it empty).
    pub fn effective_group_id(&self) -> String {
        match self.source.group_id.as_deref() {
            Some(g) if !g.is_empty() => g.to_string(),
            _ => format!("mirror-v3-{}", self.name),
        }
    }
}

// ============================================================
//   Notify (outbound webhook) - kkv-v1 drop-in for now
// ============================================================

/// Per-mirror outbound notify block. Today only the `kkv-v1` API
/// variant is supported; future variants (e.g. `nats-v1`, a
/// `kkv-v2` with auth) hang off the same block without re-shaping.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct Notify {
    pub api: NotifyApi,
    /// One or more downstream targets. Each target carries its own
    /// URL and fan-out mode. Multi-target notify fan-out is parallel
    /// and per-target outcomes resolve independently.
    pub targets: Vec<NotifyTarget>,
    #[serde(default)]
    pub trigger: NotifyTrigger,
    /// Per-request HTTP timeout. Independent of retry policy: timing
    /// out is one of the six outcomes whose action is configurable.
    /// Spec default: 5000 ms.
    #[serde(default = "default_notify_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub retry: NotifyRetry,
    #[serde(default)]
    pub outcomes: NotifyOutcomes,
}

/// The wire-contract variant this notify block speaks. Today only
/// the legacy kkv shape exists. New variants must explicitly opt
/// in - kkv-v1 is not the default to avoid silently changing
/// behaviour if we ever add e.g. a kkv-v2 with auth.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum NotifyApi {
    /// `POST /kafka-keyvalue/v1/updates` with the legacy kkv body:
    /// `{ topic, offsets, updates: { <key>: null } }`. Matches the
    /// `@yolean/kafka-keyvalue` Node client's
    /// `getOnUpdateRoute()` / `ON_UPDATE_DEFAULT_PATH`.
    KkvV1,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct NotifyTarget {
    /// Full URL of the target. A URL without a path (or `/`) gets
    /// kkv-v1's `/kafka-keyvalue/v1/updates`, the path every
    /// `@yolean/kafka-keyvalue` consumer mounts.
    pub url: String,
    /// How the URL's host is resolved. `none` (default) sends one
    /// POST to a single keep-alive connection; `dns-a` resolves
    /// the host to its full A/AAAA record set and POSTs to every
    /// returned address concurrently - the K8s-headless-Service
    /// fan-out path without a Kubernetes API dependency.
    #[serde(default)]
    pub fan_out: FanOut,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "kebab-case")]
pub enum FanOut {
    /// Standard DNS, single keep-alive connection. Adequate for a
    /// non-K8s target or a single-replica deployment.
    #[default]
    None,
    /// Resolve the URL's host to all A/AAAA records and POST to
    /// every address concurrently. Headless Kubernetes Services
    /// return one A-record per pod, giving the same fan-out the
    /// legacy kkv did via the Endpoints API.
    DnsA,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct NotifyTrigger {
    pub on: TriggerOn,
    /// Required when `on: source-consume`; forbidden when
    /// `on: destination-flush` (the destination's own flush
    /// triggers ARE the debounce in that mode). Defaults to
    /// `{ max-records: 100, max-time-ms: 250 }`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub debounce: Option<NotifyDebounce>,
}

impl Default for NotifyTrigger {
    fn default() -> Self {
        Self {
            on: TriggerOn::default(),
            // `Some(...)` so the YAML-omitted case still has the
            // spec-default {100, 250} window when source-consume
            // applies. Validator can still reject explicit
            // `destination-flush + debounce`.
            debounce: Some(NotifyDebounce::default()),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "kebab-case")]
pub enum TriggerOn {
    /// POST as soon as the consume loop hands a record to the
    /// mirror - bounded by the `debounce` window. Default;
    /// matches legacy kkv behaviour.
    #[default]
    SourceConsume,
    /// POST when *every* destination has durably committed past
    /// the batch's high-water offset. The notify body's offset
    /// range matches the flushed snapshot's `from`–`to`. Wrong
    /// for cache invalidation; right for downstream archival
    /// hints.
    DestinationFlush,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct NotifyDebounce {
    pub max_records: u64,
    pub max_time_ms: u64,
}

impl Default for NotifyDebounce {
    fn default() -> Self {
        Self {
            max_records: 100,
            max_time_ms: 250,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct NotifyRetry {
    pub max_attempts: u32,
    pub backoff_ms: u64,
}

impl Default for NotifyRetry {
    fn default() -> Self {
        Self {
            max_attempts: 5,
            backoff_ms: 100,
        }
    }
}

fn default_notify_timeout_ms() -> u64 {
    5000
}

/// The six request outcomes and what each one means for the mirror.
/// Per-field omission falls back to the spec-default for that
/// outcome only (one outcome being explicit doesn't force the
/// others to be).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct NotifyOutcomes {
    #[serde(default = "default_outcome_timeout")]
    pub timeout: NotifyOutcome,
    #[serde(default = "default_outcome_connrefused")]
    pub connrefused: NotifyOutcome,
    /// HTTP 2xx - the only success outcome.
    #[serde(rename = "2xx", default = "default_outcome_2xx")]
    pub two_xx: NotifyOutcome,
    /// HTTP 3xx - almost always misconfiguration on a webhook.
    #[serde(rename = "3xx", default = "default_outcome_3xx")]
    pub three_xx: NotifyOutcome,
    /// HTTP 4xx - receiver says "your request is wrong";
    /// retrying the same payload doesn't help.
    #[serde(rename = "4xx", default = "default_outcome_4xx")]
    pub four_xx: NotifyOutcome,
    /// HTTP 5xx - receiver is transiently broken; retry per
    /// policy and fail on exhaustion.
    #[serde(rename = "5xx", default = "default_outcome_5xx")]
    pub five_xx: NotifyOutcome,
}

impl Default for NotifyOutcomes {
    fn default() -> Self {
        Self {
            timeout: default_outcome_timeout(),
            connrefused: default_outcome_connrefused(),
            two_xx: default_outcome_2xx(),
            three_xx: default_outcome_3xx(),
            four_xx: default_outcome_4xx(),
            five_xx: default_outcome_5xx(),
        }
    }
}

fn default_outcome_timeout() -> NotifyOutcome {
    NotifyOutcome {
        retry: true,
        final_: FinalAction::Fail,
    }
}
fn default_outcome_connrefused() -> NotifyOutcome {
    NotifyOutcome {
        retry: true,
        final_: FinalAction::Fail,
    }
}
fn default_outcome_2xx() -> NotifyOutcome {
    NotifyOutcome {
        retry: false,
        final_: FinalAction::Accept,
    }
}
fn default_outcome_3xx() -> NotifyOutcome {
    NotifyOutcome {
        retry: false,
        final_: FinalAction::Fail,
    }
}
fn default_outcome_4xx() -> NotifyOutcome {
    NotifyOutcome {
        retry: false,
        final_: FinalAction::Fail,
    }
}
fn default_outcome_5xx() -> NotifyOutcome {
    NotifyOutcome {
        retry: true,
        final_: FinalAction::Fail,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct NotifyOutcome {
    /// If `true`, the request is retried per [`NotifyRetry`] before
    /// [`Self::final_`] is applied. If `false`, the action in
    /// [`Self::final_`] is taken on the first attempt.
    pub retry: bool,
    /// What happens once retries (if any) are exhausted.
    #[serde(rename = "final")]
    pub final_: FinalAction,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum FinalAction {
    /// Treat the batch as delivered, advance.
    Accept,
    /// Log WARN, drop the batch, advance.
    Skip,
    /// Mirror task errors out; orchestrator restarts; mirror
    /// replays from durable state on restart.
    Fail,
}

/// HTTP read-access block. Multiple API surfaces can be enabled on
/// the same mirror; each is configured by its presence under its
/// own key. The map shape (rather than the original `{ api: ... }`
/// enum) lets a mirror opt into more than one API and keeps room
/// for per-API knobs without further config reshaping.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct HttpAccess {
    /// `/cache/v1/{mirror}/raw/{key}` etc. mounted at the mirror's
    /// own name. Required if `cache-v1-main` is set. See the
    /// `mirror-cache` crate for behavior and the committed OpenAPI
    /// 3.1 spec in `schemas/mirror-v3.cache.openapi.json`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_v1: Option<CacheV1Config>,
    /// `/cache/v1/raw/{key}` etc. mounted at the unprefixed path,
    /// dispatching to this mirror's per-mirror view. At most one
    /// mirror in the whole config may set this; the validator
    /// rejects more than one so a `cache-v1-main` consumer sees a
    /// single deterministic view. Migration aid; once every consumer
    /// has moved to `/cache/v1/{mirror}/...` it can be removed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_v1_main: Option<CacheV1MainConfig>,
}

/// Per-API configuration block for `cache-v1`. Empty today, populated
/// as the field is given operator-tunable knobs.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CacheV1Config {}

/// Per-API configuration block for `cache-v1-main`. Empty today.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CacheV1MainConfig {}

impl HttpAccess {
    /// `true` if any API surface is enabled. Used at validator and
    /// supervisor sites that don't care which one.
    pub fn any_enabled(&self) -> bool {
        self.cache_v1.is_some() || self.cache_v1_main.is_some()
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct KafkaSource {
    pub bootstrap_servers: String,
    /// How the consumer authenticates and encrypts. Omitted: `PLAINTEXT`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub security: Option<KafkaSecurity>,
    /// librdkafka's `client.rack`: the zone the consumer runs in, so a
    /// broker with a rack-aware replica selector (KIP-392) lets it fetch
    /// from an in-sync replica in the same zone. Empty or omitted: not
    /// sent, and the consumer fetches from the leader. Meant for env
    /// interpolation from the pod's zone, `client-rack: ${POD_ZONE:-}`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_rack: Option<String>,
    /// The consumer group the mirror commits its progress to (default
    /// `mirror-v3-<mirror name>`): consumer-group lag for monitoring,
    /// and for a notify mirror the point re-delivery resumes from after
    /// a restart. Destination positions never come from it. An empty value
    /// is the default. Two mirrors may not commit one group for the same
    /// topic and partition.
    /// Required when `security.protocol` is `SASL_*`: a credential is
    /// granted groups by name or prefix, which the default is in none of.
    #[serde(default)]
    pub group_id: Option<String>,
}

/// Authentication and encryption of a Kafka client, as librdkafka's
/// `security.protocol`, `sasl.*` and `ssl.ca.pem`. Secrets are named by
/// the environment variables that hold them, as S3 credentials are, so
/// the config holds no secret and a PEM or password needs no YAML
/// quoting. The values of a client Secret map onto it without code:
///
/// ```yaml
/// security:
///   protocol: ${KAFKA_SECURITY_PROTOCOL}   # PLAINTEXT, SSL, SASL_PLAINTEXT or SASL_SSL
///   sasl:
///     mechanism: SCRAM-SHA-512
///     username-env: KAFKA_USERNAME
///     password-env: KAFKA_PASSWORD
///   ca-pem-env: KAFKA_CA_PEM              # may be unset: then the system's CAs
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct KafkaSecurity {
    /// librdkafka's `security.protocol`.
    pub protocol: SecurityProtocol,
    /// Required with `SASL_PLAINTEXT` and `SASL_SSL`, refused with the
    /// others.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sasl: Option<KafkaSasl>,
    /// Name of the environment variable holding the PEM certificates the
    /// client trusts for the brokers' TLS certificates (`ssl.ca.pem`).
    /// Unset or empty: the system's CA certificates. Used with `SSL` and
    /// `SASL_SSL` only, so one config serves a cluster with TLS and one
    /// without, where the variable comes from an optional Secret key.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ca_pem_env: Option<String>,
}

/// librdkafka's `security.protocol` values.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum SecurityProtocol {
    #[serde(rename = "PLAINTEXT")]
    Plaintext,
    #[serde(rename = "SSL")]
    Ssl,
    #[serde(rename = "SASL_PLAINTEXT")]
    SaslPlaintext,
    #[serde(rename = "SASL_SSL")]
    SaslSsl,
}

impl std::str::FromStr for SecurityProtocol {
    type Err = String;

    /// The names `security.protocol` takes in YAML, for CLI flags.
    fn from_str(s: &str) -> Result<Self, String> {
        [
            SecurityProtocol::Plaintext,
            SecurityProtocol::Ssl,
            SecurityProtocol::SaslPlaintext,
            SecurityProtocol::SaslSsl,
        ]
        .into_iter()
        .find(|p| p.as_str() == s)
        .ok_or_else(|| format!("{s:?} is not one of PLAINTEXT, SSL, SASL_PLAINTEXT, SASL_SSL"))
    }
}

impl SecurityProtocol {
    pub fn as_str(self) -> &'static str {
        match self {
            SecurityProtocol::Plaintext => "PLAINTEXT",
            SecurityProtocol::Ssl => "SSL",
            SecurityProtocol::SaslPlaintext => "SASL_PLAINTEXT",
            SecurityProtocol::SaslSsl => "SASL_SSL",
        }
    }

    /// Whether the client authenticates with SASL.
    pub fn sasl(self) -> bool {
        matches!(
            self,
            SecurityProtocol::SaslPlaintext | SecurityProtocol::SaslSsl
        )
    }

    fn tls(self) -> bool {
        matches!(self, SecurityProtocol::Ssl | SecurityProtocol::SaslSsl)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct KafkaSasl {
    /// librdkafka's `sasl.mechanism`. Defaults to `SCRAM-SHA-512`.
    #[serde(default)]
    pub mechanism: SaslMechanism,
    /// Name of the environment variable holding the user name.
    pub username_env: String,
    /// Name of the environment variable holding the password.
    pub password_env: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, JsonSchema)]
pub enum SaslMechanism {
    #[default]
    #[serde(rename = "SCRAM-SHA-512")]
    ScramSha512,
    #[serde(rename = "SCRAM-SHA-256")]
    ScramSha256,
    #[serde(rename = "PLAIN")]
    Plain,
}

impl std::str::FromStr for SaslMechanism {
    type Err = String;

    /// The names `security.sasl.mechanism` takes in YAML, for CLI flags.
    fn from_str(s: &str) -> Result<Self, String> {
        [
            SaslMechanism::ScramSha512,
            SaslMechanism::ScramSha256,
            SaslMechanism::Plain,
        ]
        .into_iter()
        .find(|m| m.as_str() == s)
        .ok_or_else(|| format!("{s:?} is not one of SCRAM-SHA-512, SCRAM-SHA-256, PLAIN"))
    }
}

impl SaslMechanism {
    pub fn as_str(self) -> &'static str {
        match self {
            SaslMechanism::ScramSha512 => "SCRAM-SHA-512",
            SaslMechanism::ScramSha256 => "SCRAM-SHA-256",
            SaslMechanism::Plain => "PLAIN",
        }
    }
}

/// A variable that [`KafkaSecurity`] names but the environment does
/// not hold. The message names the variable, never a value.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("environment variable {name} ({field}) is not set or empty")]
pub struct MissingEnv {
    pub name: String,
    pub field: &'static str,
}

impl KafkaSecurity {
    /// The librdkafka properties for this block, with the secrets read
    /// from `env`.
    pub fn client_properties(
        &self,
        env: &dyn envsubst::Env,
    ) -> Result<Vec<(String, String)>, MissingEnv> {
        let required = |name: &str, field: &'static str| {
            env.lookup(name)
                .filter(|v| !v.is_empty())
                .ok_or_else(|| MissingEnv {
                    name: name.to_string(),
                    field,
                })
        };
        let mut props = vec![(
            "security.protocol".to_string(),
            self.protocol.as_str().to_string(),
        )];
        if let Some(sasl) = &self.sasl {
            props.push((
                "sasl.mechanism".to_string(),
                sasl.mechanism.as_str().to_string(),
            ));
            props.push((
                "sasl.username".to_string(),
                required(&sasl.username_env, "sasl.username-env")?,
            ));
            props.push((
                "sasl.password".to_string(),
                required(&sasl.password_env, "sasl.password-env")?,
            ));
        }
        if self.protocol.tls() {
            if let Some(pem) = self
                .ca_pem_env
                .as_deref()
                .and_then(|name| env.lookup(name))
                .filter(|v| !v.trim().is_empty())
            {
                props.push(("ssl.ca.pem".to_string(), pem));
            }
        }
        Ok(props)
    }

    /// The rules a config's `security` block is held to; `at` names the
    /// block in the error.
    pub fn validate(&self, at: &str) -> Result<(), LoadError> {
        match (self.protocol.sasl(), self.sasl.is_some()) {
            (true, false) => Err(LoadError::Validation(format!(
                "{at}: security.protocol {} needs `security.sasl`",
                self.protocol.as_str()
            ))),
            (false, true) => Err(LoadError::Validation(format!(
                "{at}: security.sasl is set, but security.protocol {} does not authenticate \
                 with SASL; use SASL_PLAINTEXT or SASL_SSL",
                self.protocol.as_str()
            ))),
            _ => Ok(()),
        }
    }
}

impl KafkaSource {
    /// The librdkafka properties of every client of the source, beyond
    /// `bootstrap.servers`: [`KafkaSecurity::client_properties`] and
    /// `client.rack`.
    pub fn client_properties(
        &self,
        env: &dyn envsubst::Env,
    ) -> Result<Vec<(String, String)>, MissingEnv> {
        let mut props = match &self.security {
            Some(s) => s.client_properties(env)?,
            None => Vec::new(),
        };
        if let Some(rack) = self.client_rack.as_deref().filter(|r| !r.is_empty()) {
            props.push(("client.rack".to_string(), rack.to_string()));
        }
        Ok(props)
    }
}

impl KafkaDestination {
    /// The librdkafka properties of the destination's clients, beyond
    /// `bootstrap.servers`: [`KafkaSecurity::client_properties`].
    pub fn client_properties(
        &self,
        env: &dyn envsubst::Env,
    ) -> Result<Vec<(String, String)>, MissingEnv> {
        match &self.security {
            Some(s) => s.client_properties(env),
            None => Ok(Vec::new()),
        }
    }
}

/// Schema for a record column (`key` or `value`). `type` is the only
/// field today; future extensions (schema-registry refs, codecs) hang
/// off this block.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct ColumnConfig {
    #[serde(rename = "type", default)]
    pub kind: ColumnType,
}

/// Topic-schema declaration for a record column (`key` or `value`).
///
/// The variant describes *what the data is* and the validation
/// contract the mirror enforces at encode. How the destination
/// represents the column is destination-specific:
///
/// - **Kafka destinations**: the record is passed through as-is; the
///   declared type acts as a validation gate (non-UTF-8 input under
///   `utf8`/`json`/`json-parseable`, unparseable JSON under
///   `json-parseable` → mirror fails with the offending offset).
/// - **Filesystem/S3 + parquet**: every variant lands as `Utf8`.
///   `bytes` is base64-encoded; `utf8`/`json`/`json-parseable` are
///   stored verbatim. Extension metadata tags the field for
///   downstream consumers:
///
///   | Variant           | Parquet | Field metadata                          |
///   | ----------------- | ------- | --------------------------------------- |
///   | `bytes`           | `Utf8`  | `ARROW:extension:name = mirror_v3.bytes_base64` |
///   | `utf8`            | `Utf8`  | (none)                                  |
///   | `json`            | `Utf8`  | `ARROW:extension:name = arrow.json`     |
///   | `json-parseable`  | `Utf8`  | `ARROW:extension:name = arrow.json`     |
///
/// - **Filesystem/S3 + ndjson**: only the default (`utf8`) is
///   accepted today; other variants are rejected at config load.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "kebab-case")]
pub enum ColumnType {
    /// Arbitrary bytes. No validation. For Kafka destinations the
    /// record passes through unchanged; for Parquet destinations the
    /// bytes are base64-encoded into a `Utf8` column (storage
    /// detail). Use for protobuf-keyed topics or other binary
    /// payloads.
    Bytes,
    /// UTF-8 string. Non-UTF-8 input is a hard `Encode` error at the
    /// mirror, with the offending source offset.
    #[default]
    Utf8,
    /// UTF-8 string carrying a JSON document. Same encode contract as
    /// `utf8` (UTF-8 enforced, payload *not* parsed). On Parquet
    /// destinations the column field is tagged with the `arrow.json`
    /// canonical extension as a hint to downstream consumers.
    Json,
    /// UTF-8 string carrying a JSON document, *parseability-gated*.
    /// In addition to the UTF-8 check, the encoder feeds each
    /// non-null payload through `serde_json` and rejects any record
    /// that does not parse, with the offending source offset.
    JsonParseable,
}

/// Kafka-destination timestamp behaviour.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "kebab-case")]
pub enum TimestampMode {
    /// Pass `record.timestamp_ms` to the producer. Destination
    /// stores it as CreateTime.
    #[default]
    Source,
    /// Do not pass an explicit timestamp; the destination broker
    /// stamps the record itself.
    Destination,
}

/// Compaction strategy. Reserved for future variants (e.g. windowed,
/// range). Default is "no compaction" (omit the field).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "kebab-case")]
pub enum Compaction {
    /// Kafka-style log compaction: keep the latest value per key.
    /// Each Parquet file is a full materialized snapshot. Null-value
    /// records are interpreted as tombstones (the key is removed
    /// from the materialized view). Null keys and non-UTF-8 keys are
    /// hard errors at encode time.
    Log,
}

/// Envelope format for Filesystem and S3 destinations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
#[serde(rename_all = "kebab-case")]
pub enum DestinationFormat {
    /// Apache Parquet. Columnar, embedded schema, compressed.
    /// Standard data-lake format - readable by DuckDB / Athena /
    /// Spark out of the box.
    #[default]
    Parquet,
    /// Newline-delimited JSON, one record per line, base64-encoded
    /// binary fields. Operator-friendly for `jq` debugging; larger
    /// on disk than Parquet. Incompatible with non-default `keys`,
    /// `values` and `compaction`.
    Ndjson,
}

/// Parquet compression codec. Only meaningful when [`DestinationFormat::Parquet`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, JsonSchema, Default)]
pub enum ParquetCompression {
    /// Zstd level 1: strong compression, fast decode. Default.
    #[default]
    #[serde(rename = "zstd-1")]
    Zstd1,
    /// Zstd level 3: smaller files, slower encode.
    #[serde(rename = "zstd-3")]
    Zstd3,
    /// Snappy: fast, larger files than zstd.
    #[serde(rename = "snappy")]
    Snappy,
    /// LZ4: fast, larger files than zstd.
    #[serde(rename = "lz4")]
    Lz4,
    /// No compression. Debug-friendly; not recommended in production.
    #[serde(rename = "uncompressed")]
    Uncompressed,
}

/// Flush triggers for blob-style mirrors (Filesystem, S3). The three
/// size/time triggers must be set; any one tripping causes a flush
/// (set a trigger to a very large number to effectively disable it).
/// The optional `daily` trigger adds a wall-clock-UTC boundary on top.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct FlushTriggers {
    /// Maximum time, in milliseconds, between flushes.
    pub max_time_ms: u64,
    /// Maximum buffered bytes before a flush.
    pub max_bytes: u64,
    /// Maximum buffered source offsets before a flush.
    pub max_offsets: u64,
    /// Optional once-per-day wall-clock-UTC flush boundary.
    #[serde(default)]
    pub daily: Option<DailyFlush>,
}

/// Wall-clock-UTC daily flush boundary. Naive implementation: on
/// startup, schedule the next future occurrence of `at_utc`; when
/// the clock crosses it, flush any buffered records and advance to
/// tomorrow's slot. If the buffer is empty at the boundary, the
/// slot is silently skipped (no zero-record file).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
pub struct DailyFlush {
    /// UTC wall-clock time of day, `HH:MM` or `HH:MM:SS`.
    pub at_utc: String,
}

#[derive(Debug, thiserror::Error)]
pub enum AtUtcError {
    #[error("at-utc must be HH:MM or HH:MM:SS, got {0:?}")]
    Format(String),
    #[error("at-utc out of range (HH 0-23, MM 0-59, SS 0-59), got {0:?}")]
    Range(String),
}

impl DailyFlush {
    /// Parse `at_utc` to seconds since UTC midnight, `0..86400`.
    pub fn parse_at_utc(&self) -> Result<u32, AtUtcError> {
        let parts: Vec<&str> = self.at_utc.split(':').collect();
        let (h_s, m_s, s_s) = match parts.as_slice() {
            [h, m] => (*h, *m, "0"),
            [h, m, s] => (*h, *m, *s),
            _ => return Err(AtUtcError::Format(self.at_utc.clone())),
        };
        let h: u32 = h_s
            .parse()
            .map_err(|_| AtUtcError::Format(self.at_utc.clone()))?;
        let m: u32 = m_s
            .parse()
            .map_err(|_| AtUtcError::Format(self.at_utc.clone()))?;
        let s: u32 = s_s
            .parse()
            .map_err(|_| AtUtcError::Format(self.at_utc.clone()))?;
        if h > 23 || m > 59 || s > 59 {
            return Err(AtUtcError::Range(self.at_utc.clone()));
        }
        Ok(h * 3600 + m * 60 + s)
    }
}

#[cfg(test)]
mod daily_tests {
    use super::*;

    fn d(s: &str) -> DailyFlush {
        DailyFlush { at_utc: s.into() }
    }

    #[test]
    fn parses_hh_mm_ss() {
        assert_eq!(d("00:00:00").parse_at_utc().unwrap(), 0);
        assert_eq!(d("00:00:01").parse_at_utc().unwrap(), 1);
        assert_eq!(d("01:02:03").parse_at_utc().unwrap(), 3723);
        assert_eq!(d("23:59:59").parse_at_utc().unwrap(), 86399);
    }

    #[test]
    fn parses_hh_mm() {
        assert_eq!(d("00:00").parse_at_utc().unwrap(), 0);
        assert_eq!(d("12:34").parse_at_utc().unwrap(), 45240);
        assert_eq!(d("23:59").parse_at_utc().unwrap(), 86340);
    }

    #[test]
    fn rejects_out_of_range() {
        assert!(matches!(
            d("24:00").parse_at_utc(),
            Err(AtUtcError::Range(_))
        ));
        assert!(matches!(
            d("00:60").parse_at_utc(),
            Err(AtUtcError::Range(_))
        ));
        assert!(matches!(
            d("00:00:60").parse_at_utc(),
            Err(AtUtcError::Range(_))
        ));
        assert!(matches!(
            d("99:99:99").parse_at_utc(),
            Err(AtUtcError::Range(_))
        ));
    }

    #[test]
    fn rejects_garbage() {
        assert!(matches!(d("").parse_at_utc(), Err(AtUtcError::Format(_))));
        assert!(matches!(
            d("abc").parse_at_utc(),
            Err(AtUtcError::Format(_))
        ));
        assert!(matches!(d("12").parse_at_utc(), Err(AtUtcError::Format(_))));
        assert!(matches!(
            d("1:2:3:4").parse_at_utc(),
            Err(AtUtcError::Format(_))
        ));
        assert!(matches!(
            d("12:").parse_at_utc(),
            Err(AtUtcError::Format(_))
        ));
    }
}

/// JSON Schema for [`Config`]. Use this from `xtask gen-schema` to
/// regenerate `schemas/mirror-v3.config.schema.json`.
pub fn schema() -> Schema {
    schema_for!(Config)
}

#[derive(Debug, thiserror::Error)]
pub enum LoadError {
    #[error("reading config file {path:?}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("parsing config: {0}")]
    Parse(#[from] serde_yaml::Error),
    #[error("invalid config: {0}")]
    Validation(String),
    #[error("env interpolation: {0}")]
    EnvSubst(#[from] envsubst::EnvSubstError),
}

/// Load and validate config from a YAML string, expanding any
/// `${VAR}` / `${VAR:-default}` / `$$` references against the
/// process environment first. See [`envsubst`] for the syntax.
pub fn load_from_str(yaml: &str) -> Result<Config, LoadError> {
    load_from_str_with_env(yaml, &envsubst::OsEnv)
}

/// Test-friendly variant of [`load_from_str`] that resolves env-subst
/// references through a caller-supplied [`envsubst::Env`] instead of
/// the real process environment.
pub fn load_from_str_with_env(yaml: &str, env: &dyn envsubst::Env) -> Result<Config, LoadError> {
    let expanded = envsubst::expand(yaml, env)?;
    let cfg: Config = serde_yaml::from_str(&expanded)?;
    validate(&cfg)?;
    Ok(cfg)
}

pub fn load_from_path(path: &Path) -> Result<Config, LoadError> {
    let bytes = std::fs::read(path).map_err(|source| LoadError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    let yaml = std::str::from_utf8(&bytes).map_err(|e| {
        LoadError::Validation(format!("config file {path:?} is not valid UTF-8: {e}"))
    })?;
    load_from_str(yaml)
}

/// Cross-field validation that can't be expressed in serde attributes.
fn validate(cfg: &Config) -> Result<(), LoadError> {
    let mut seen_names: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for m in &cfg.mirrors {
        if !seen_names.insert(&m.name) {
            return Err(LoadError::Validation(format!(
                "mirror name {:?} appears more than once",
                m.name
            )));
        }
        validate_mirror(m)?;
    }
    // Cross-mirror: two blob destinations writing the same directory
    // are two writers of one chain, the corruption the single-writer
    // invariant exists to prevent: the destination path holds no
    // topic.
    let mut blob_dirs: std::collections::HashMap<String, &str> = std::collections::HashMap::new();
    for m in &cfg.mirrors {
        for d in &m.destinations {
            let dir = match d {
                Destination::S3(s3) => format!(
                    "s3://{}/{}{}/{}",
                    s3.bucket,
                    s3.prefix
                        .as_deref()
                        .map(|p| format!("{}/", p.trim_matches('/')))
                        .unwrap_or_default(),
                    d.effective_name(&m.name),
                    m.partition
                ),
                Destination::Filesystem(fs) => format!(
                    "{}/{}/{}",
                    fs.root.display(),
                    d.effective_name(&m.name),
                    m.partition
                ),
                Destination::Kafka(_) => continue,
            };
            if let Some(other) = blob_dirs.insert(dir.clone(), &m.name) {
                return Err(LoadError::Validation(format!(
                    "mirrors {other:?} and {:?} both write {dir}; give one destination another \
                     `name`, prefix or bucket",
                    m.name
                )));
            }
        }
    }
    // Cross-mirror: commits are kept per (group, topic, partition), so
    // two mirrors of one partition with one group overwrite each other's
    // committed offset: lag monitoring shows either, and a notify
    // mirror's re-delivery after a restart resumes from the other's.
    let mut groups: std::collections::HashMap<(String, &str, u32), &str> =
        std::collections::HashMap::new();
    for m in &cfg.mirrors {
        let group = m.effective_group_id();
        if let Some(other) = groups.insert((group.clone(), &m.topic, m.partition), &m.name) {
            return Err(LoadError::Validation(format!(
                "mirrors {other:?} and {:?} both commit consumer group {group:?} for {}/{}; \
                 give one of them a `source.group-id` of its own",
                m.name, m.topic, m.partition
            )));
        }
    }
    // Cross-mirror: `cache-v1-main` mounts the unprefixed
    // /cache/v1/... routes onto exactly one mirror's view. Two
    // mains would race over the same paths so the supervisor would
    // never know which mirror to dispatch to; reject up front.
    let mains: Vec<&str> = cfg
        .mirrors
        .iter()
        .filter(|m| {
            m.http_access
                .as_ref()
                .and_then(|h| h.cache_v1_main.as_ref())
                .is_some()
        })
        .map(|m| m.name.as_str())
        .collect();
    if mains.len() > 1 {
        return Err(LoadError::Validation(format!(
            "`http-access.cache-v1-main` may be set on at most one mirror; \
             found on: {mains:?}"
        )));
    }
    Ok(())
}

/// Path segments the `/cache/v1/...` router already binds at the
/// top of the per-mirror tree. A mirror named after one of these
/// would make `/cache/v1/{mirror}/raw/{key}` ambiguous against the
/// literal `/cache/v1/keys` etc., so the validator refuses.
const RESERVED_MIRROR_NAMES_AT_CACHE_V1: &[&str] = &["raw", "offset", "keys", "values"];

fn validate_mirror(m: &Mirror) -> Result<(), LoadError> {
    if let Some(security) = &m.source.security {
        security.validate(&format!("mirror {:?} source", m.name))?;
        // An authenticated credential is granted consumer groups by name
        // or prefix, which the default group (named after the mirror)
        // is in no grant's: the mirror would be denied, at every start
        // and every commit.
        if security.protocol.sasl() && m.source.group_id.as_deref().is_none_or(str::is_empty) {
            return Err(LoadError::Validation(format!(
                "mirror {:?} source: security.protocol {} authenticates the mirror, and its \
                 credential is granted consumer groups by name or prefix; set \
                 `source.group-id` to a group it is granted (the default, {:?}, is not \
                 chosen for any grant)",
                m.name,
                security.protocol.as_str(),
                m.effective_group_id()
            )));
        }
    }
    for d in &m.destinations {
        if let Destination::Kafka(KafkaDestination {
            security: Some(security),
            ..
        }) = d
        {
            security.validate(&format!(
                "mirror {:?} destination {:?}",
                m.name,
                d.effective_name(&m.name)
            ))?;
        }
    }
    // Destinations-empty is allowed ONLY when notify is set with at
    // least one target (the "notify-only mirror" shape - see
    // WEBHOOKS.md). Other rules in this function are then either
    // skipped (everything destination-shaped) or applied with
    // tighter restrictions (e.g. http-access forbidden).
    if m.destinations.is_empty() {
        validate_no_destinations(m)?;
    } else {
        validate_destinations(m)?;
    }
    validate_http_and_notify(m)
}

fn validate_destinations(m: &Mirror) -> Result<(), LoadError> {
    // Per-destination identifiers: explicit `name` is required when a
    // mirror has more than one destination (otherwise the default
    // `mirror.name` would collide). With exactly one destination,
    // the default is unambiguous and `name` is optional.
    let multi = m.destinations.len() > 1;
    let mut seen_dest_names: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (i, d) in m.destinations.iter().enumerate() {
        if multi && raw_destination_name(d).is_none() {
            return Err(LoadError::Validation(format!(
                "mirror {:?}: destination[{i}] requires an explicit `name` \
                 (mirrors with multiple destinations cannot share the default \
                 `name = mirror.name`)",
                m.name
            )));
        }
        let effective = d.effective_name(&m.name);
        if !seen_dest_names.insert(effective.clone()) {
            return Err(LoadError::Validation(format!(
                "mirror {:?}: destination name {:?} appears more than once",
                m.name, effective
            )));
        }
    }
    for d in &m.destinations {
        if let Destination::S3(S3Destination {
            encryption: Encryption::ParquetKeys(k),
            ..
        }) = d
        {
            if !m
                .format
                .is_some_and(|f| matches!(f, DestinationFormat::Parquet))
            {
                return Err(LoadError::Validation(format!(
                    "mirror {:?}: encrypted S3 destinations need `format: parquet` (written out)",
                    m.name
                )));
            }
            if !is_key_id(&k.key_id) {
                return Err(LoadError::Validation(format!(
                    "mirror {:?}: encryption key-id {:?} is not a key id ([a-z0-9][a-z0-9-]{{0,31}})",
                    m.name, k.key_id
                )));
            }
        }
    }
    for d in &m.destinations {
        let Some(retention) = d.retention() else {
            continue;
        };
        let name = d.effective_name(&m.name);
        if retention.max_age_days == 0 {
            return Err(LoadError::Validation(format!(
                "mirror {:?}: destination {name:?}: `retention.max-age-days` must be at least 1",
                m.name
            )));
        }
        if m.compaction.is_some() {
            return Err(LoadError::Validation(format!(
                "mirror {:?}: destination {name:?}: `retention` needs append mode; a \
                 `compaction: log` chain keeps only its latest snapshot anyway",
                m.name
            )));
        }
        if let Destination::S3(s3) = d {
            if s3.credentials.trim.is_none() {
                return Err(LoadError::Validation(format!(
                    "mirror {:?}: destination {name:?}: `retention` needs `credentials.trim`, \
                     the identity `mirror-v3 trim` lists, HEADs, writes floor markers and \
                     deletes with",
                    m.name
                )));
            }
        }
        if let Some(lock_days) = retention.lock_days {
            if !matches!(d, Destination::S3(_)) {
                return Err(LoadError::Validation(format!(
                    "mirror {:?}: destination {name:?}: `retention.lock-days` needs an S3 \
                     destination: a filesystem has no retention lock",
                    m.name
                )));
            }
            if lock_days == 0 {
                return Err(LoadError::Validation(format!(
                    "mirror {:?}: destination {name:?}: `retention.lock-days` must be at least 1",
                    m.name
                )));
            }
            if lock_days > retention.max_age_days {
                return Err(LoadError::Validation(format!(
                    "mirror {:?}: destination {name:?}: `retention.lock-days` ({lock_days}) is \
                     greater than `max-age-days` ({}): the lock would outlive the deletion",
                    m.name, retention.max_age_days
                )));
            }
        }
    }
    let has_blob = m.destinations.iter().any(|d| d.is_blob());
    let has_kafka = m.destinations.iter().any(|d| !d.is_blob());

    // Encoding/flush settings: required when any blob destination is
    // present; rejected when every destination is Kafka.
    if !has_blob {
        for (field, present) in [
            ("format", m.format.is_some()),
            ("compression", m.compression.is_some()),
            ("compaction", m.compaction.is_some()),
            ("flush", m.flush.is_some()),
        ] {
            if present {
                return Err(LoadError::Validation(format!(
                    "mirror {:?}: `{field}` is only valid when at least one destination is \
                     filesystem/s3",
                    m.name
                )));
            }
        }
    }

    if !has_kafka && m.timestamp_mode.is_some() {
        return Err(LoadError::Validation(format!(
            "mirror {:?}: `timestamp-mode` only affects Kafka destinations; \
             this mirror has none",
            m.name
        )));
    }

    if has_blob {
        if m.flush.is_none() {
            return Err(LoadError::Validation(format!(
                "mirror {:?}: `flush` is required when any destination is filesystem/s3",
                m.name
            )));
        }
        let format = m.format.unwrap_or_default();
        let keys = m.keys.unwrap_or_default();
        let values = m.values.unwrap_or_default();
        if matches!(format, DestinationFormat::Ndjson) {
            if !matches!(keys.kind, ColumnType::Utf8) || !matches!(values.kind, ColumnType::Utf8) {
                return Err(LoadError::Validation(format!(
                    "mirror {:?}: ndjson does not honour `keys`/`values` types; \
                     remove them or switch to `format: parquet`",
                    m.name
                )));
            }
            if m.compaction.is_some() {
                return Err(LoadError::Validation(format!(
                    "mirror {:?}: `compaction` requires `format: parquet`",
                    m.name
                )));
            }
        }
    }
    if m.http_access.as_ref().is_some_and(HttpAccess::any_enabled)
        && m.keys.is_some_and(|k| matches!(k.kind, ColumnType::Bytes))
    {
        return Err(LoadError::Validation(format!(
            "mirror {:?}: `http-access` requires `keys.type` ∈ {{utf8, json, json-parseable}}; \
             /cache/v1 routes keys through URL path segments",
            m.name
        )));
    }
    Ok(())
}

/// `http-access` and `notify`, whatever the destinations. A cache is
/// built from the source (its low watermark), so it needs no
/// destination.
fn validate_http_and_notify(m: &Mirror) -> Result<(), LoadError> {
    if let Some(http) = m.http_access.as_ref() {
        // `cache-v1-main` mounts the unprefixed /cache/v1/... routes
        // onto this mirror's per-mirror view; it has no value without
        // the underlying per-mirror surface (and there is no separate
        // legacy data path).
        if http.cache_v1_main.is_some() && http.cache_v1.is_none() {
            return Err(LoadError::Validation(format!(
                "mirror {:?}: `http-access.cache-v1-main` requires `http-access.cache-v1` \
                 on the same mirror",
                m.name
            )));
        }
        // The /cache/v1/{mirror}/raw/{key} router uses {mirror} as a
        // path parameter directly under /cache/v1/. Names like
        // `keys` would collide with the literal /cache/v1/keys path
        // serving cache-v1-main.
        if http.cache_v1.is_some() && RESERVED_MIRROR_NAMES_AT_CACHE_V1.contains(&m.name.as_str()) {
            return Err(LoadError::Validation(format!(
                "mirror {:?}: name collides with a `/cache/v1/...` literal segment ({:?}); \
                 rename the mirror to enable `http-access.cache-v1`",
                m.name, RESERVED_MIRROR_NAMES_AT_CACHE_V1
            )));
        }
    }

    // Notify on a mirror with destinations: per WEBHOOKS.md, the
    // notify body says "go re-read via /cache/v1/raw/<key>". That's
    // only meaningful when the per-mirror `cache-v1` API is enabled.
    if let Some(notify) = m.notify.as_ref() {
        let has_http = m.http_access.as_ref().is_some_and(HttpAccess::any_enabled);
        if m.destinations.is_empty() && !has_http {
            // The notify-only shape (WEBHOOKS.md): no store at all.
            return validate_notify_shared(m, notify);
        }
        // kkv-v1 consumers (the Node client, gateway's Go client)
        // re-read every notified key from the unprefixed
        // /cache/v1/raw/{key}, which only `cache-v1-main` mounts; with
        // per-mirror routes alone every refetch is a 404 and every
        // update is dropped.
        let has_main = m
            .http_access
            .as_ref()
            .is_some_and(|h| h.cache_v1.is_some() && h.cache_v1_main.is_some());
        if !has_main {
            return Err(LoadError::Validation(format!(
                "mirror {:?}: `notify` requires `http-access: {{ cache-v1: {{}}, cache-v1-main: {{}} }}` \
                 on the same mirror: kkv-v1 consumers re-read notified keys from the unprefixed \
                 /cache/v1/raw/{{key}}, which only cache-v1-main serves",
                m.name
            )));
        }
        validate_notify_shared(m, notify)?;
    }
    Ok(())
}

/// Validation rules that apply to every notify block regardless of
/// whether the mirror has destinations. URL parses, targets
/// non-empty, debounce sanity, retry sanity, timeout sanity.
fn validate_notify_shared(m: &Mirror, notify: &Notify) -> Result<(), LoadError> {
    if notify.targets.is_empty() {
        return Err(LoadError::Validation(format!(
            "mirror {:?}: `notify.targets` must contain at least one entry",
            m.name
        )));
    }
    for (i, t) in notify.targets.iter().enumerate() {
        match url::Url::parse(&t.url) {
            Ok(u) => {
                let scheme = u.scheme();
                if scheme != "http" && scheme != "https" {
                    return Err(LoadError::Validation(format!(
                        "mirror {:?}: notify.targets[{i}].url must use scheme http or https, \
                         got {scheme:?}",
                        m.name
                    )));
                }
                if u.host_str().map(str::is_empty).unwrap_or(true) {
                    return Err(LoadError::Validation(format!(
                        "mirror {:?}: notify.targets[{i}].url has no host",
                        m.name
                    )));
                }
            }
            Err(e) => {
                return Err(LoadError::Validation(format!(
                    "mirror {:?}: notify.targets[{i}].url is not a valid URL: {e}",
                    m.name
                )));
            }
        }
    }
    if notify.timeout_ms < 1 {
        return Err(LoadError::Validation(format!(
            "mirror {:?}: `notify.timeout-ms` must be >= 1",
            m.name
        )));
    }
    if notify.retry.max_attempts < 1 {
        return Err(LoadError::Validation(format!(
            "mirror {:?}: `notify.retry.max-attempts` must be >= 1",
            m.name
        )));
    }
    if notify.retry.backoff_ms < 1 {
        return Err(LoadError::Validation(format!(
            "mirror {:?}: `notify.retry.backoff-ms` must be >= 1",
            m.name
        )));
    }
    match notify.trigger.on {
        TriggerOn::SourceConsume => {
            // `debounce` is required (the constructor default
            // populates it; explicit `debounce: null` is rejected).
            let debounce = notify.trigger.debounce.as_ref().ok_or_else(|| {
                LoadError::Validation(format!(
                    "mirror {:?}: `notify.trigger.debounce` is required when \
                     `trigger.on: source-consume`",
                    m.name
                ))
            })?;
            if debounce.max_records < 1 {
                return Err(LoadError::Validation(format!(
                    "mirror {:?}: `notify.trigger.debounce.max-records` must be >= 1",
                    m.name
                )));
            }
            if debounce.max_time_ms < 1 {
                return Err(LoadError::Validation(format!(
                    "mirror {:?}: `notify.trigger.debounce.max-time-ms` must be >= 1",
                    m.name
                )));
            }
        }
        TriggerOn::DestinationFlush => {
            // The destination's own flush triggers ARE the debounce
            // in this mode. Explicit debounce is redundant noise; we
            // could tolerate it, but rejecting catches typos and
            // makes the spec's "no `debounce` block applies" rule
            // observable.
            if notify.trigger.debounce.is_some() {
                return Err(LoadError::Validation(format!(
                    "mirror {:?}: `notify.trigger.debounce` is forbidden when \
                     `trigger.on: destination-flush`; the destination flush triggers are the \
                     debounce in that mode",
                    m.name
                )));
            }
            // The spec also rejects `destination-flush` on kafka-only
            // mirrors - kafka commits per-record and has no
            // observable batch flushes. That rule is enforced
            // transitively here: notify requires http-access, and
            // http-access is incompatible with kafka-only destinations
            // (see `has_blob` checks above), so any kafka-only mirror
            // with a notify block is already rejected with a clearer
            // message before this point. No separate check needed.
        }
    }
    Ok(())
}

/// A mirror without destinations is a cache (`http-access`), a notify
/// feed (`notify`), or both. Destination-shaped fields have nothing to
/// apply to, and `destination-flush` has no destination to wait for.
fn validate_no_destinations(m: &Mirror) -> Result<(), LoadError> {
    let has_http = m.http_access.as_ref().is_some_and(HttpAccess::any_enabled);
    if m.notify.is_none() && !has_http {
        return Err(LoadError::Validation(format!(
            "mirror {:?}: `destinations` must contain at least one entry, unless the mirror \
             serves a cache (`http-access`) or notifies (`notify`)",
            m.name
        )));
    }
    for (field, present) in [
        ("format", m.format.is_some()),
        ("compression", m.compression.is_some()),
        ("keys", m.keys.is_some()),
        ("values", m.values.is_some()),
        ("compaction", m.compaction.is_some()),
        ("flush", m.flush.is_some()),
        ("timestamp-mode", m.timestamp_mode.is_some()),
    ] {
        if present {
            return Err(LoadError::Validation(format!(
                "mirror {:?}: a mirror without destinations cannot set `{field}`; \
                 there is nothing for it to apply to",
                m.name
            )));
        }
    }
    if let Some(notify) = m.notify.as_ref() {
        if matches!(notify.trigger.on, TriggerOn::DestinationFlush) {
            return Err(LoadError::Validation(format!(
                "mirror {:?}: a mirror without destinations must use `trigger.on: source-consume` \
                 (no destinations to flush)",
                m.name
            )));
        }
    }
    Ok(())
}

/// The observability compactor's key id: `[a-z0-9][a-z0-9-]{0,31}`.
fn is_key_id(id: &str) -> bool {
    let b = id.as_bytes();
    !b.is_empty()
        && b.len() <= 32
        && (b[0].is_ascii_lowercase() || b[0].is_ascii_digit())
        && b.iter()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || *c == b'-')
}

fn raw_destination_name(d: &Destination) -> Option<&str> {
    match d {
        Destination::Kafka(k) => k.name.as_deref(),
        Destination::Filesystem(fs) => fs.name.as_deref(),
        Destination::S3(s3) => s3.name.as_deref(),
    }
}
