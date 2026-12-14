use mirror_config::{
    load_from_str, CacheV1Config, ColumnConfig, ColumnType, Compaction, Config, Destination,
    DestinationFormat, Encryption, EncryptionNone, FilesystemDestination, FlushTriggers,
    HttpAccess, KafkaDestination, KafkaSource, Mirror, S3Credentials, S3Destination, S3Key,
    TimestampMode,
};
use std::path::PathBuf;

const MINIMAL_KAFKA: &str = r#"
mirrors:
  - name: operations
    source:
      bootstrap-servers: kafka-source:9092
    topic: operations-v1
    partition: 0
    destinations:
      - type: kafka
        bootstrap-servers: redpanda:9092
"#;

#[test]
fn parses_minimal_kafka_config() {
    let cfg = load_from_str(MINIMAL_KAFKA).expect("must parse");
    assert_eq!(
        cfg,
        Config {
            mirrors: vec![Mirror {
                name: "operations".into(),
                source: KafkaSource {
                    bootstrap_servers: "kafka-source:9092".into(),
                    security: None,
                    client_rack: None,
                    group_id: None,
                },
                topic: "operations-v1".into(),
                partition: 0,
                destinations: vec![Destination::Kafka(KafkaDestination {
                    name: None,
                    bootstrap_servers: "redpanda:9092".into(),
                    security: None,
                    topic: None,
                    affects_readiness: true,
                })],
                format: None,
                compression: None,
                keys: None,
                values: None,
                compaction: None,
                flush: None,
                timestamp_mode: None,
                http_access: None,
                enabled: None,
                notify: None,
            }],
        }
    );
    // Kafka destination defaults: name → mirror.name, topic → mirror.topic
    let dest = &cfg.mirrors[0].destinations[0];
    assert_eq!(dest.effective_name(&cfg.mirrors[0].name), "operations");
    // Defaults: enabled is None in YAML, is_enabled() reports true.
    assert!(cfg.mirrors[0].is_enabled());
}

#[test]
fn kafka_destination_topic_override_parses() {
    let yaml = r#"
mirrors:
  - name: archive
    source: { bootstrap-servers: source:9092 }
    topic: orders
    partition: 0
    destinations:
      - type: kafka
        bootstrap-servers: backup:9092
        topic: orders-backup
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    let dest = match &cfg.mirrors[0].destinations[0] {
        Destination::Kafka(k) => k,
        _ => panic!("expected kafka destination"),
    };
    assert_eq!(dest.topic.as_deref(), Some("orders-backup"));
}

#[test]
fn partition_is_required() {
    let yaml = r#"
mirrors:
  - name: operations
    source:
      bootstrap-servers: kafka-source:9092
    topic: operations-v1
    destinations:
      - type: kafka
        bootstrap-servers: redpanda:9092
"#;
    let err = load_from_str(yaml).expect_err("partition is required");
    let msg = format!("{err}");
    assert!(
        msg.contains("partition"),
        "error must mention the missing field, got: {msg}"
    );
}

#[test]
fn parses_filesystem_destination_with_per_mirror_encoding() {
    let yaml = r#"
mirrors:
  - name: operations
    source:
      bootstrap-servers: kafka-source:9092
    topic: operations-v1
    partition: 0
    destinations:
      - type: filesystem
        root: /var/mirror-v3
    flush:
      max-time-ms: 5000
      max-bytes: 1048576
      max-offsets: 1000
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    assert_eq!(
        cfg.mirrors[0].destinations[0],
        Destination::Filesystem(FilesystemDestination {
            name: None,
            root: PathBuf::from("/var/mirror-v3"),
            retention: None,
            affects_readiness: true,
        })
    );
    let m = &cfg.mirrors[0];
    assert_eq!(m.format, None);
    assert_eq!(m.keys, None);
    assert_eq!(m.values, None);
    assert_eq!(m.compaction, None);
    assert_eq!(
        m.flush,
        Some(FlushTriggers {
            max_time_ms: 5000,
            max_bytes: 1_048_576,
            max_offsets: 1000,
            daily: None,
        })
    );
}

#[test]
fn parses_s3_destination_with_endpoint_only() {
    let yaml = r#"
mirrors:
  - name: operations
    source:
      bootstrap-servers: kafka-source:9092
    topic: operations-v1
    partition: 0
    destinations:
      - type: s3
        endpoint: http://versitygw:7070
        region: us-east-1
        bucket: mirror-v3
        credentials:
          write: { access-key-id-env: S3_WRITE_ACCESS_KEY_ID, secret-access-key-env: S3_WRITE_SECRET_ACCESS_KEY }
          read: { access-key-id-env: S3_READ_ACCESS_KEY_ID, secret-access-key-env: S3_READ_SECRET_ACCESS_KEY }
        encryption: none
        prefix: archive/
    flush:
      max-time-ms: 60000
      max-bytes: 16777216
      max-offsets: 10000
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    assert_eq!(
        cfg.mirrors[0].destinations[0],
        Destination::S3(S3Destination {
            name: None,
            endpoint: Some("http://versitygw:7070".into()),
            region: "us-east-1".into(),
            bucket: "mirror-v3".into(),
            prefix: Some("archive/".into()),
            credentials: S3Credentials {
                write: S3Key {
                    access_key_id_env: "S3_WRITE_ACCESS_KEY_ID".into(),
                    secret_access_key_env: "S3_WRITE_SECRET_ACCESS_KEY".into(),
                },
                read: S3Key {
                    access_key_id_env: "S3_READ_ACCESS_KEY_ID".into(),
                    secret_access_key_env: "S3_READ_SECRET_ACCESS_KEY".into(),
                },
                trim: None,
            },
            encryption: Encryption::None(EncryptionNone::None),
            retention: None,
            affects_readiness: true,
        })
    );
}

#[test]
fn affects_readiness_defaults_true_and_overrides() {
    let yaml = r#"
mirrors:
  - name: dual
    source: { bootstrap-servers: source:9092 }
    topic: dual
    partition: 0
    destinations:
      - type: kafka
        name: primary
        bootstrap-servers: primary:9092
      - type: kafka
        name: ghost
        bootstrap-servers: ghost:9092
        affects-readiness: false
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    let dests = &cfg.mirrors[0].destinations;
    assert!(
        dests[0].affects_readiness(),
        "default must be true when omitted"
    );
    assert!(
        !dests[1].affects_readiness(),
        "explicit affects-readiness: false must round-trip"
    );
}

#[test]
fn tee_fs_and_s3_with_explicit_names_parses() {
    // The PoC payoff: one mirror, two destinations, distinct names.
    let yaml = r#"
mirrors:
  - name: orders
    source: { bootstrap-servers: source:9092 }
    topic: orders
    partition: 0
    destinations:
      - type: filesystem
        name: local-archive
        root: /var/mirror
      - type: s3
        name: offsite-archive
        region: us-east-1
        bucket: orders-archive
        credentials:
          write: { access-key-id-env: S3_WRITE_ACCESS_KEY_ID, secret-access-key-env: S3_WRITE_SECRET_ACCESS_KEY }
          read: { access-key-id-env: S3_READ_ACCESS_KEY_ID, secret-access-key-env: S3_READ_SECRET_ACCESS_KEY }
        encryption: none
    format: parquet
    flush:
      max-time-ms: 5000
      max-bytes: 67108864
      max-offsets: 10000
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    assert_eq!(cfg.mirrors[0].destinations.len(), 2);
    assert_eq!(
        cfg.mirrors[0].destinations[0].effective_name(&cfg.mirrors[0].name),
        "local-archive"
    );
    assert_eq!(
        cfg.mirrors[0].destinations[1].effective_name(&cfg.mirrors[0].name),
        "offsite-archive"
    );
}

#[test]
fn parses_two_mirrors_with_distinct_encoding() {
    // One process, two mirrors against one S3 bucket, each with its
    // own encoding profile.
    let yaml = r#"
mirrors:
  - name: orders
    source: { bootstrap-servers: redpanda:9092 }
    topic: orders
    partition: 0
    destinations:
      - type: s3
        endpoint: http://versitygw:7070
        region: us-east-1
        bucket: cache
        credentials:
          write: { access-key-id-env: S3_WRITE_ACCESS_KEY_ID, secret-access-key-env: S3_WRITE_SECRET_ACCESS_KEY }
          read: { access-key-id-env: S3_READ_ACCESS_KEY_ID, secret-access-key-env: S3_READ_SECRET_ACCESS_KEY }
        encryption: none
        prefix: archive/
    format: parquet
    compression: zstd-1
    values: { type: json }
    flush:
      max-time-ms: 5000
      max-bytes: 67108864
      max-offsets: 10000
  - name: user-states
    source: { bootstrap-servers: redpanda:9092 }
    topic: user-states
    partition: 0
    destinations:
      - type: s3
        endpoint: http://versitygw:7070
        region: us-east-1
        bucket: cache
        credentials:
          write: { access-key-id-env: S3_WRITE_ACCESS_KEY_ID, secret-access-key-env: S3_WRITE_SECRET_ACCESS_KEY }
          read: { access-key-id-env: S3_READ_ACCESS_KEY_ID, secret-access-key-env: S3_READ_SECRET_ACCESS_KEY }
        encryption: none
        prefix: archive/
    format: parquet
    compression: zstd-1
    compaction: log
    flush:
      max-time-ms: 5000
      max-bytes: 67108864
      max-offsets: 10000
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    assert_eq!(cfg.mirrors.len(), 2);
    let orders = &cfg.mirrors[0];
    let user_states = &cfg.mirrors[1];
    assert_eq!(orders.format, Some(DestinationFormat::Parquet));
    assert_eq!(
        orders.values,
        Some(ColumnConfig {
            kind: ColumnType::Json
        })
    );
    assert_eq!(orders.compaction, None);
    assert_eq!(user_states.compaction, Some(Compaction::Log));
    assert_eq!(user_states.values, None);
}

#[test]
fn unknown_field_on_destination_is_rejected() {
    let yaml = r#"
mirrors:
  - name: operations
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: kafka
        bootstrap-servers: redpanda:9092
        typo_field: 123
"#;
    let err = load_from_str(yaml).expect_err("unknown field must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("typo_field") || msg.contains("unknown field"),
        "got: {msg}"
    );
}

#[test]
fn unknown_field_on_mirror_is_rejected() {
    let yaml = r#"
mirrors:
  - name: operations
    source:
      bootstrap-servers: kafka-source:9092
    topic: operations-v1
    partition: 0
    destinations:
      - type: kafka
        bootstrap-servers: redpanda:9092
    typo_field: 123
"#;
    let err = load_from_str(yaml).expect_err("unknown field must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("typo_field") || msg.contains("unknown field"),
        "got: {msg}"
    );
}

#[test]
fn encoding_fields_forbidden_for_kafka_only_mirrors() {
    let yaml = r#"
mirrors:
  - name: operations
    source:
      bootstrap-servers: kafka-source:9092
    topic: operations-v1
    partition: 0
    destinations:
      - type: kafka
        bootstrap-servers: redpanda:9092
    format: parquet
"#;
    let err = load_from_str(yaml).expect_err("format on kafka-only mirror must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("format") && msg.contains("filesystem/s3"),
        "got: {msg}"
    );
}

#[test]
fn timestamp_mode_forbidden_when_no_kafka_destination() {
    let yaml = r#"
mirrors:
  - name: operations
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: filesystem
        root: /tmp/mirror
    timestamp-mode: destination
    flush:
      max-time-ms: 5000
      max-bytes: 1000
      max-offsets: 100
"#;
    let err = load_from_str(yaml).expect_err("timestamp-mode on fs-only mirror must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("timestamp-mode") && msg.contains("Kafka"),
        "got: {msg}"
    );
}

#[test]
fn flush_required_for_blob_destinations() {
    let yaml = r#"
mirrors:
  - name: operations
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: filesystem
        root: /tmp/mirror
"#;
    let err = load_from_str(yaml).expect_err("missing flush must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("flush") && msg.contains("required"),
        "got: {msg}"
    );
}

#[test]
fn parses_kafka_destination_with_per_mirror_timestamp_mode() {
    let yaml = r#"
mirrors:
  - name: operations
    source: { bootstrap-servers: kafka-source:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: kafka
        bootstrap-servers: redpanda:9092
    timestamp-mode: destination
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    assert_eq!(
        cfg.mirrors[0].timestamp_mode,
        Some(TimestampMode::Destination)
    );
}

#[test]
fn compaction_log_with_default_keys_parses() {
    let yaml = r#"
mirrors:
  - name: states
    source: { bootstrap-servers: kafka:9092 }
    topic: states
    partition: 0
    destinations:
      - type: filesystem
        root: /tmp/mirror
    compaction: log
    flush:
      max-time-ms: 5000
      max-bytes: 1000
      max-offsets: 100
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    assert_eq!(cfg.mirrors[0].compaction, Some(Compaction::Log));
    assert_eq!(cfg.mirrors[0].keys, None);
}

#[test]
fn compaction_log_requires_parquet_format() {
    let yaml = r#"
mirrors:
  - name: states
    source: { bootstrap-servers: kafka:9092 }
    topic: states
    partition: 0
    destinations:
      - type: filesystem
        root: /tmp/mirror
    format: ndjson
    compaction: log
    flush:
      max-time-ms: 5000
      max-bytes: 1000
      max-offsets: 100
"#;
    let err = load_from_str(yaml).expect_err("compaction + ndjson must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("compaction") && msg.contains("parquet"),
        "got: {msg}"
    );
}

#[test]
fn keys_and_values_default_to_utf8() {
    let yaml = r#"
mirrors:
  - name: ops
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: filesystem
        root: /tmp/mirror
    keys: {}
    values: {}
    flush:
      max-time-ms: 5000
      max-bytes: 1000
      max-offsets: 100
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    assert_eq!(
        cfg.mirrors[0].keys,
        Some(ColumnConfig {
            kind: ColumnType::Utf8
        })
    );
    assert_eq!(
        cfg.mirrors[0].values,
        Some(ColumnConfig {
            kind: ColumnType::Utf8
        })
    );
}

#[test]
fn keys_bytes_base64_parses() {
    let yaml = r#"
mirrors:
  - name: ops
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: filesystem
        root: /tmp/mirror
    keys: { type: bytes }
    flush:
      max-time-ms: 5000
      max-bytes: 1000
      max-offsets: 100
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    assert_eq!(
        cfg.mirrors[0].keys,
        Some(ColumnConfig {
            kind: ColumnType::Bytes
        })
    );
}

#[test]
fn ndjson_rejects_non_default_keys_or_values() {
    let yaml = r#"
mirrors:
  - name: ops
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: filesystem
        root: /tmp/mirror
    format: ndjson
    values: { type: json }
    flush:
      max-time-ms: 5000
      max-bytes: 1000
      max-offsets: 100
"#;
    let err = load_from_str(yaml).expect_err("ndjson + non-default values must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("ndjson") && msg.contains("parquet"),
        "got: {msg}"
    );
}

#[test]
fn duplicate_mirror_names_are_rejected() {
    let yaml = r#"
mirrors:
  - name: ops
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: kafka
        bootstrap-servers: redpanda:9092
  - name: ops
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 1
    destinations:
      - type: kafka
        bootstrap-servers: redpanda:9092
"#;
    let err = load_from_str(yaml).expect_err("duplicate mirror name must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("ops") && msg.contains("more than once"),
        "got: {msg}"
    );
}

#[test]
fn multiple_mirrors_parse() {
    let yaml = r#"
mirrors:
  - name: ops-p0
    source: { bootstrap-servers: kafka:9092 }
    topic: operations-v1
    partition: 0
    destinations:
      - type: filesystem
        root: /var/mirror-v3
    flush:
      max-time-ms: 5000
      max-bytes: 1048576
      max-offsets: 1000
  - name: ops-p1
    source: { bootstrap-servers: kafka:9092 }
    topic: operations-v1
    partition: 1
    destinations:
      - type: filesystem
        root: /var/mirror-v3
    flush:
      max-time-ms: 5000
      max-bytes: 1048576
      max-offsets: 1000
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    assert_eq!(cfg.mirrors.len(), 2);
    assert_eq!(cfg.mirrors[1].partition, 1);
}

#[test]
fn http_access_cache_v1_parses() {
    let yaml = r#"
mirrors:
  - name: user-states
    source: { bootstrap-servers: kafka:9092 }
    topic: user-states
    partition: 0
    destinations:
      - type: filesystem
        root: /tmp/mirror
    http-access:
      cache-v1: {}
    flush:
      max-time-ms: 5000
      max-bytes: 1000
      max-offsets: 100
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    assert_eq!(
        cfg.mirrors[0].http_access,
        Some(HttpAccess {
            cache_v1: Some(CacheV1Config {}),
            cache_v1_main: None,
        })
    );
}

/// The cache is built from the source, so a mirror whose only
/// destination is Kafka may serve one too.
#[test]
fn http_access_allowed_on_kafka_only_mirrors() {
    let yaml = r#"
mirrors:
  - name: operations
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: kafka
        bootstrap-servers: redpanda:9092
    http-access:
      cache-v1: {}
"#;
    let cfg = load_from_str(yaml).expect("http-access with a kafka destination");
    assert!(cfg.mirrors[0].http_access.is_some());
}

#[test]
fn http_access_rejects_bytes_keys() {
    let yaml = r#"
mirrors:
  - name: ops
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: filesystem
        root: /tmp/mirror
    keys: { type: bytes }
    http-access:
      cache-v1: {}
    flush:
      max-time-ms: 5000
      max-bytes: 1000
      max-offsets: 100
"#;
    let err = load_from_str(yaml).expect_err("http-access + bytes-keys must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("http-access") && msg.contains("utf8"),
        "got: {msg}"
    );
}

#[test]
fn http_access_works_without_compaction() {
    let yaml = r#"
mirrors:
  - name: cache-only
    source: { bootstrap-servers: kafka:9092 }
    topic: orders
    partition: 0
    destinations:
      - type: filesystem
        root: /tmp/mirror
    http-access:
      cache-v1: {}
    flush:
      max-time-ms: 5000
      max-bytes: 1000
      max-offsets: 100
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    assert_eq!(cfg.mirrors[0].compaction, None);
    assert!(cfg.mirrors[0].http_access.is_some());
}

#[test]
fn empty_destinations_rejected() {
    let yaml = r#"
mirrors:
  - name: ops
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations: []
"#;
    let err = load_from_str(yaml).expect_err("empty destinations must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("destinations") && msg.contains("at least one"),
        "got: {msg}"
    );
}

#[test]
fn multi_destination_without_explicit_names_rejected() {
    // Two destinations defaulting to mirror.name → collision; force
    // operator to set names so logs/metrics can attribute correctly.
    let yaml = r#"
mirrors:
  - name: ops
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: filesystem
        root: /tmp/a
      - type: filesystem
        root: /tmp/b
    flush:
      max-time-ms: 5000
      max-bytes: 1000
      max-offsets: 100
"#;
    let err = load_from_str(yaml).expect_err("must reject duplicate default names");
    let msg = format!("{err}");
    assert!(msg.contains("explicit `name`"), "got: {msg}");
}

#[test]
fn multi_destination_with_duplicate_explicit_names_rejected() {
    let yaml = r#"
mirrors:
  - name: ops
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: filesystem
        name: same
        root: /tmp/a
      - type: filesystem
        name: same
        root: /tmp/b
    flush:
      max-time-ms: 5000
      max-bytes: 1000
      max-offsets: 100
"#;
    let err = load_from_str(yaml).expect_err("must reject duplicate dest names");
    let msg = format!("{err}");
    assert!(
        msg.contains("destination name") && msg.contains("more than once"),
        "got: {msg}"
    );
}

#[test]
fn mixed_kafka_and_blob_destinations_parse() {
    // The mixed-tee case: Kafka destination alongside a blob
    // destination. flush is required (for the blob); timestamp-mode
    // is allowed (for the Kafka). format/compression apply to the
    // blob.
    let yaml = r#"
mirrors:
  - name: orders
    source: { bootstrap-servers: source:9092 }
    topic: orders
    partition: 0
    destinations:
      - type: kafka
        name: mirror-broker
        bootstrap-servers: mirror:9092
      - type: filesystem
        name: archive
        root: /var/mirror
    format: parquet
    timestamp-mode: source
    flush:
      max-time-ms: 5000
      max-bytes: 67108864
      max-offsets: 10000
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    assert_eq!(cfg.mirrors[0].destinations.len(), 2);
    assert_eq!(cfg.mirrors[0].timestamp_mode, Some(TimestampMode::Source));
    assert_eq!(cfg.mirrors[0].format, Some(DestinationFormat::Parquet));
}

#[test]
fn http_access_cache_v1_main_requires_cache_v1() {
    // Without the per-mirror surface there's no view for the
    // unprefixed /cache/v1/... paths to dispatch to.
    let yaml = r#"
mirrors:
  - name: ops
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations:
      - type: filesystem
        root: /tmp/mirror
    http-access:
      cache-v1-main: {}
    flush: { max-time-ms: 5000, max-bytes: 1000, max-offsets: 100 }
"#;
    let err = load_from_str(yaml).expect_err("cache-v1-main alone must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("cache-v1-main") && msg.contains("requires `http-access.cache-v1`"),
        "got: {msg}"
    );
}

#[test]
fn http_access_cache_v1_main_at_most_one_mirror() {
    let yaml = r#"
mirrors:
  - name: ops
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations: [{ type: filesystem, root: /tmp/ops }]
    http-access: { cache-v1: {}, cache-v1-main: {} }
    flush: { max-time-ms: 5000, max-bytes: 1000, max-offsets: 100 }
  - name: users
    source: { bootstrap-servers: kafka:9092 }
    topic: users
    partition: 0
    destinations: [{ type: filesystem, root: /tmp/users }]
    http-access: { cache-v1: {}, cache-v1-main: {} }
    flush: { max-time-ms: 5000, max-bytes: 1000, max-offsets: 100 }
"#;
    let err = load_from_str(yaml).expect_err("two cache-v1-main mirrors must be rejected");
    let msg = format!("{err}");
    assert!(
        msg.contains("cache-v1-main") && msg.contains("at most one"),
        "got: {msg}"
    );
}

#[test]
fn http_access_cache_v1_main_one_mirror_ok() {
    // Singleton is allowed; sibling mirror enables only cache-v1.
    let yaml = r#"
mirrors:
  - name: ops
    source: { bootstrap-servers: kafka:9092 }
    topic: ops
    partition: 0
    destinations: [{ type: filesystem, root: /tmp/ops }]
    http-access: { cache-v1: {}, cache-v1-main: {} }
    flush: { max-time-ms: 5000, max-bytes: 1000, max-offsets: 100 }
  - name: users
    source: { bootstrap-servers: kafka:9092 }
    topic: users
    partition: 0
    destinations: [{ type: filesystem, root: /tmp/users }]
    http-access: { cache-v1: {} }
    flush: { max-time-ms: 5000, max-bytes: 1000, max-offsets: 100 }
"#;
    let cfg = load_from_str(yaml).expect("must parse");
    assert!(cfg.mirrors[0]
        .http_access
        .as_ref()
        .unwrap()
        .cache_v1_main
        .is_some());
    assert!(cfg.mirrors[1]
        .http_access
        .as_ref()
        .unwrap()
        .cache_v1_main
        .is_none());
}

#[test]
fn http_access_rejects_mirror_name_colliding_with_literal_path_segment() {
    // Mirror named `keys` would make /cache/v1/keys/raw/<key> race
    // against the literal /cache/v1/keys served for cache-v1-main.
    for name in ["raw", "offset", "keys", "values"] {
        let yaml = format!(
            r#"
mirrors:
  - name: {name}
    source: {{ bootstrap-servers: kafka:9092 }}
    topic: t
    partition: 0
    destinations: [{{ type: filesystem, root: /tmp/m }}]
    http-access: {{ cache-v1: {{}} }}
    flush: {{ max-time-ms: 5000, max-bytes: 1000, max-offsets: 100 }}
"#
        );
        let err = load_from_str(&yaml)
            .err()
            .unwrap_or_else(|| panic!("mirror name {name:?} must be rejected"));
        let msg = format!("{err}");
        assert!(
            msg.contains("collides") && msg.contains(name),
            "name {name:?}, got: {msg}"
        );
    }
}

#[test]
fn two_mirrors_writing_one_blob_directory_are_rejected() {
    let yaml = r#"
mirrors:
  - name: a
    source: { bootstrap-servers: k:9092 }
    topic: ops
    partition: 0
    destinations:
      - { type: filesystem, name: archive, root: /data }
    flush: { max-time-ms: 1000, max-bytes: 1000, max-offsets: 10 }
  - name: b
    source: { bootstrap-servers: k:9092 }
    topic: other
    partition: 0
    destinations:
      - { type: filesystem, name: archive, root: /data }
    flush: { max-time-ms: 1000, max-bytes: 1000, max-offsets: 10 }
"#;
    let err = load_from_str(yaml).expect_err("one directory, two writers");
    assert!(
        format!("{err}").contains("both write /data/archive/0"),
        "{err}"
    );
}

#[test]
fn two_mirrors_committing_one_group_for_one_partition_are_rejected() {
    let mirror = |name: &str, topic: &str, group: &str| {
        format!(
            r#"
  - name: {name}
    source: {{ bootstrap-servers: k:9092, group-id: {group} }}
    topic: {topic}
    partition: 0
    destinations: [{{ type: kafka, bootstrap-servers: r:9092 }}]
"#
        )
    };
    let same = format!(
        "mirrors:{}{}",
        mirror("a", "ops", "g"),
        mirror("b", "ops", "g")
    );
    let err = load_from_str(&same).expect_err("one group, one partition, two mirrors");
    assert!(
        format!("{err}").contains("both commit consumer group \"g\" for ops/0"),
        "{err}"
    );
    let other_topic = format!(
        "mirrors:{}{}",
        mirror("a", "ops", "g"),
        mirror("b", "users", "g")
    );
    load_from_str(&other_topic).expect("a group commits per topic and partition");
}

fn s3_mirror_yaml(encryption: &str, format: &str) -> String {
    format!(
        r#"
mirrors:
  - name: ops
    source: {{ bootstrap-servers: k:9092 }}
    topic: ops
    partition: 0
    destinations:
      - type: s3
        region: example-region
        bucket: b
        credentials:
          write: {{ access-key-id-env: W_ID, secret-access-key-env: W_SECRET }}
          read: {{ access-key-id-env: R_ID, secret-access-key-env: R_SECRET }}
{encryption}
{format}
    flush: {{ max-time-ms: 1000, max-bytes: 1000, max-offsets: 10 }}
"#
    )
}

#[test]
fn s3_encryption_must_be_written_out() {
    let err = load_from_str(&s3_mirror_yaml("", "")).expect_err("encryption is required");
    assert!(format!("{err}").contains("encryption"), "{err}");
}

#[test]
fn s3_encryption_none_and_keys_parse() {
    let cfg = load_from_str(&s3_mirror_yaml("        encryption: none", "")).unwrap();
    let Destination::S3(s3) = &cfg.mirrors[0].destinations[0] else {
        panic!()
    };
    assert_eq!(s3.encryption, Encryption::None(EncryptionNone::None));
    let cfg = load_from_str(&s3_mirror_yaml(
        "        encryption: { keys-dir: /keys, key-id: k1 }",
        "    format: parquet",
    ))
    .unwrap();
    let Destination::S3(s3) = &cfg.mirrors[0].destinations[0] else {
        panic!()
    };
    assert_eq!(
        s3.encryption,
        Encryption::ParquetKeys(mirror_config::ParquetKeys {
            keys_dir: "/keys".into(),
            key_id: "k1".into()
        })
    );
}

#[test]
fn s3_encryption_needs_explicit_parquet_and_a_key_id() {
    let err = load_from_str(&s3_mirror_yaml(
        "        encryption: { keys-dir: /keys, key-id: k1 }",
        "",
    ))
    .expect_err("format must be written out");
    assert!(format!("{err}").contains("format: parquet"), "{err}");
    let err = load_from_str(&s3_mirror_yaml(
        "        encryption: { keys-dir: /keys, key-id: K1 }",
        "    format: parquet",
    ))
    .expect_err("bad key id");
    assert!(format!("{err}").contains("not a key id"), "{err}");
}

fn retention_yaml(destination: &str, compaction: &str) -> String {
    format!(
        r#"
mirrors:
  - name: audit
    source: {{ bootstrap-servers: k:9092 }}
    topic: audit
    partition: 0
    destinations:
{destination}
    format: parquet
{compaction}
    flush: {{ max-time-ms: 1000, max-bytes: 1000, max-offsets: 10 }}
"#
    )
}

const S3_WITH_TRIM: &str = r#"      - type: s3
        region: example-region
        bucket: b
        credentials:
          write: { access-key-id-env: W_ID, secret-access-key-env: W_SECRET }
          read: { access-key-id-env: R_ID, secret-access-key-env: R_SECRET }
          trim: { access-key-id-env: T_ID, secret-access-key-env: T_SECRET }
        encryption: none
        retention: { max-age-days: 400 }"#;

#[test]
fn retention_parses_on_blob_destinations() {
    let cfg = load_from_str(&retention_yaml(S3_WITH_TRIM, "")).unwrap();
    let d = &cfg.mirrors[0].destinations[0];
    assert_eq!(
        d.retention(),
        Some(&mirror_config::Retention {
            max_age_days: 400,
            lock_days: None
        })
    );
    let Destination::S3(s3) = d else { panic!() };
    assert_eq!(
        s3.credentials.trim,
        Some(S3Key {
            access_key_id_env: "T_ID".into(),
            secret_access_key_env: "T_SECRET".into(),
        })
    );
    let cfg = load_from_str(&retention_yaml(
        "      - type: filesystem\n        root: /data\n        retention: { max-age-days: 30 }",
        "",
    ))
    .unwrap();
    assert_eq!(
        cfg.mirrors[0].destinations[0].retention(),
        Some(&mirror_config::Retention {
            max_age_days: 30,
            lock_days: None
        })
    );
}

#[test]
fn retention_needs_a_trim_identity_append_mode_and_a_positive_age() {
    let no_trim = S3_WITH_TRIM.replace(
        "          trim: { access-key-id-env: T_ID, secret-access-key-env: T_SECRET }\n",
        "",
    );
    let err = load_from_str(&retention_yaml(&no_trim, "")).unwrap_err();
    assert!(
        format!("{err}").contains("needs `credentials.trim`"),
        "{err}"
    );
    let err = load_from_str(&retention_yaml(
        S3_WITH_TRIM,
        "    compaction: log\n    keys: { type: utf8 }",
    ))
    .unwrap_err();
    assert!(
        format!("{err}").contains("`retention` needs append mode"),
        "{err}"
    );
    let zero = S3_WITH_TRIM.replace("max-age-days: 400", "max-age-days: 0");
    let err = load_from_str(&retention_yaml(&zero, "")).unwrap_err();
    assert!(format!("{err}").contains("at least 1"), "{err}");
    let kafka = "      - type: kafka\n        bootstrap-servers: k:9092\n        retention: { max-age-days: 1 }";
    let err = load_from_str(&retention_yaml(kafka, "")).unwrap_err();
    assert!(format!("{err}").contains("retention"), "{err}");
}

#[test]
fn lock_days_parses_at_or_below_max_age_days() {
    let locked = S3_WITH_TRIM.replace(
        "retention: { max-age-days: 400 }",
        "retention: { max-age-days: 400, lock-days: 396 }",
    );
    let cfg = load_from_str(&retention_yaml(&locked, "")).unwrap();
    assert_eq!(
        cfg.mirrors[0].destinations[0].retention(),
        Some(&mirror_config::Retention {
            max_age_days: 400,
            lock_days: Some(396)
        })
    );
    let equal = S3_WITH_TRIM.replace(
        "retention: { max-age-days: 400 }",
        "retention: { max-age-days: 400, lock-days: 400 }",
    );
    load_from_str(&retention_yaml(&equal, "")).unwrap();
}

#[test]
fn lock_days_is_refused_past_max_age_days_on_compaction_and_on_a_filesystem() {
    let longer = S3_WITH_TRIM.replace(
        "retention: { max-age-days: 400 }",
        "retention: { max-age-days: 400, lock-days: 401 }",
    );
    let err = load_from_str(&retention_yaml(&longer, "")).unwrap_err();
    assert!(
        format!("{err}").contains("the lock would outlive the deletion"),
        "{err}"
    );
    let locked = S3_WITH_TRIM.replace(
        "retention: { max-age-days: 400 }",
        "retention: { max-age-days: 400, lock-days: 396 }",
    );
    let err = load_from_str(&retention_yaml(
        &locked,
        "    compaction: log\n    keys: { type: utf8 }",
    ))
    .unwrap_err();
    assert!(
        format!("{err}").contains("`retention` needs append mode"),
        "{err}"
    );
    let zero = locked.replace("lock-days: 396", "lock-days: 0");
    let err = load_from_str(&retention_yaml(&zero, "")).unwrap_err();
    assert!(
        format!("{err}").contains("`retention.lock-days` must be at least 1"),
        "{err}"
    );
    let fs = "      - type: filesystem\n        root: /data\n        retention: { max-age-days: 30, lock-days: 10 }";
    let err = load_from_str(&retention_yaml(fs, "")).unwrap_err();
    assert!(
        format!("{err}").contains("needs an S3 destination"),
        "{err}"
    );
}
