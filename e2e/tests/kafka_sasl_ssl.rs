//! A Kafka to Kafka mirror on a cluster where every client authenticates
//! with SCRAM-SHA-512 and every request is authorized by ACL.
//!
//! The mirror is configured as a deployment would be: the YAML takes the
//! bootstrap and the protocol through env interpolation and names the
//! variables that hold the credentials and the CA, which come from a
//! client Secret per topic. One config serves `SASL_SSL` and
//! `SASL_PLAINTEXT`. The broker must refuse the mirror without a
//! credential, with a wrong one, without the CA, and without the ACLs it
//! needs, and nothing may reach the destination then.
//!
//! A refusal is final: a process of `mirror-v3 run` against the broker
//! ends with an error that names what was denied (the topic, the group,
//! the login) when the credential lacks a topic's READ, a group's READ
//! or has the wrong password, and goes on when the broker is merely out
//! of reach.
//!
//! The mirror's consumer group, committed and read back over TLS under
//! the reader's prefixed group grant, and refused outside it. And
//! `restore`'s target with its own security: a backup restored with a
//! credential that may only write the target topic, and followed with
//! one that may also read it, which a resume needs.

use std::collections::HashMap;
use std::time::Duration;

use std::path::Path;
use std::sync::Arc;

use mirror_config::envsubst::Env;
use mirror_config::{Destination, KafkaSasl, KafkaSecurity, SecurityProtocol};
use mirror_core::Source;
use mirror_e2e::kafka_helpers::{
    create_topic, drain_partition, produce_records, wait_for_high_watermark,
};
use mirror_e2e::mirror_runner::{
    spawn_kafka_to_filesystem, spawn_kafka_to_kafka_with, FsMirrorSpec,
};
use mirror_e2e::secured_kafka::SecuredKafkaStack;
use mirror_envelope::{ColumnType, Format, ParquetCompression};
use mirror_fs::blob::BlobStore;
use mirror_fs::{read_all_records, FlushTriggers, FsStore};
use mirror_kafka::{
    KafkaConnection, KafkaSink, KafkaSinkConfig, KafkaSource, KafkaSourceConfig, RestoreProducer,
};
use mirror_restore::{BackupSource, ChainSource, ChainSourceConfig, OffsetMode, Reader};

const SOURCE_TOPIC: &str = "site-a.ops";
const DEST_TOPIC: &str = "site-a.ops-copy";
const GROUP: &str = "site-a.mirror-ops";

/// Reads the source topic, commits groups prefixed `site-a.`.
const READER: (&str, &str) = ("site-a.ops-reader", "reader-secret");
/// Writes the destination topic.
const WRITER: (&str, &str) = ("site-a.ops-copy-writer", "writer-secret");
/// Authenticates, and has no grant.
const NOBODY: (&str, &str) = ("site-a.nobody", "nobody-secret");
/// May see the destination topic, not write it.
const VIEWER: (&str, &str) = ("site-a.ops-copy-viewer", "viewer-secret");
/// Describes the source topic and reads groups, but may not read the topic.
const NO_TOPIC_READ: (&str, &str) = ("site-a.ops-no-topic-read", "no-topic-read-secret");
/// Reads the source topic, in no group.
const NO_GROUP_READ: (&str, &str) = ("site-a.ops-no-group-read", "no-group-read-secret");
/// Reads the group and nothing of the source topic, not even to describe it.
const NO_TOPIC_DESCRIBE: (&str, &str) = ("site-a.ops-no-describe", "no-describe-secret");

/// `with_security: false` is a config from before security existed.
fn config(with_security: bool) -> String {
    let security = |user: &str| {
        if with_security {
            format!(
                "
        security:
          protocol: ${{KAFKA_SECURITY_PROTOCOL}}
          sasl:
            mechanism: SCRAM-SHA-512
            username-env: {user}_USERNAME
            password-env: {user}_PASSWORD
          ca-pem-env: KAFKA_CA_PEM"
            )
        } else {
            String::new()
        }
    };
    format!(
        r#"
mirrors:
  - name: ops
    source:
        bootstrap-servers: ${{KAFKA_BOOTSTRAP}}
        group-id: {GROUP}
        client-rack: ${{POD_ZONE:-}}{source_security}
    topic: {SOURCE_TOPIC}
    partition: 0
    destinations:
      - type: kafka
        bootstrap-servers: ${{KAFKA_BOOTSTRAP}}
        topic: {DEST_TOPIC}{dest_security}
"#,
        source_security = security("SOURCE"),
        dest_security = security("DEST"),
    )
}

#[derive(Clone, Default)]
struct MockEnv(HashMap<String, String>);
impl Env for MockEnv {
    fn lookup(&self, name: &str) -> Option<String> {
        self.0.get(name).cloned()
    }
}

impl MockEnv {
    /// The env a deployment gets from a client Secret per topic.
    fn from_secrets(
        bootstrap: &str,
        protocol: &str,
        ca: Option<&str>,
        source: (&str, &str),
        dest: (&str, &str),
    ) -> Self {
        let mut env = HashMap::new();
        env.insert("KAFKA_BOOTSTRAP".to_string(), bootstrap.to_string());
        env.insert("KAFKA_SECURITY_PROTOCOL".to_string(), protocol.to_string());
        if let Some(ca) = ca {
            env.insert("KAFKA_CA_PEM".to_string(), ca.to_string());
        }
        env.insert("SOURCE_USERNAME".to_string(), source.0.to_string());
        env.insert("SOURCE_PASSWORD".to_string(), source.1.to_string());
        env.insert("DEST_USERNAME".to_string(), dest.0.to_string());
        env.insert("DEST_PASSWORD".to_string(), dest.1.to_string());
        env.insert("POD_ZONE".to_string(), "zone-a".to_string());
        Self(env)
    }
}

/// The source's and the destination's client config, from the YAML and
/// the env, as `mirror-v3 run` builds them.
fn clients(yaml: &str, env: &MockEnv) -> (KafkaSourceConfig, KafkaSinkConfig) {
    let cfg = mirror_config::load_from_str_with_env(yaml, env).expect("config");
    let m = &cfg.mirrors[0];
    let source = KafkaConnection::new(m.source.bootstrap_servers.clone())
        .with_properties(m.source.client_properties(env).expect("source env"));
    let Destination::Kafka(k) = &m.destinations[0] else {
        panic!("kafka destination")
    };
    let dest = KafkaConnection::new(k.bootstrap_servers.clone())
        .with_properties(k.client_properties(env).expect("destination env"));
    let mut source_cfg = KafkaSourceConfig::new(
        source,
        m.effective_group_id(),
        m.topic.clone(),
        m.partition as i32,
    );
    source_cfg.poll_timeout = Duration::from_millis(500);
    let dest_cfg = KafkaSinkConfig::new(dest, k.topic.clone().unwrap(), m.partition as i32);
    (source_cfg, dest_cfg)
}

fn init_tracing() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .try_init();
}

/// The broker, its topics, its users and their ACLs, as an administrator
/// would set them up.
async fn secured_broker() -> SecuredKafkaStack {
    let stack = SecuredKafkaStack::start().await.expect("broker");
    let admin = stack.plaintext_bootstrap();
    create_topic(&admin, SOURCE_TOPIC, 1).await.expect("topic");
    create_topic(&admin, DEST_TOPIC, 1).await.expect("topic");
    for (user, password) in [READER, WRITER, NOBODY, VIEWER] {
        stack.add_user(user, password).await.expect("user");
    }
    stack
        .allow(READER.0, &["Read", "Describe"], &["--topic", SOURCE_TOPIC])
        .await
        .expect("acl");
    stack
        .allow(
            READER.0,
            &["Read"],
            &["--resource-pattern-type", "prefixed", "--group", "site-a."],
        )
        .await
        .expect("acl");
    stack
        .allow(WRITER.0, &["Write", "Describe"], &["--topic", DEST_TOPIC])
        .await
        .expect("acl");
    stack
        .allow(VIEWER.0, &["Describe"], &["--topic", DEST_TOPIC])
        .await
        .expect("acl");
    stack
}

fn records(from: usize, to: usize) -> Vec<(String, String)> {
    (from..to)
        .map(|i| (format!("k{i:03}"), format!("v{i:03}")))
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn copies_with_scram_over_tls_and_without_tls_from_one_config() {
    init_tracing();
    let stack = secured_broker().await;
    let admin = stack.plaintext_bootstrap();
    produce_records(&admin, SOURCE_TOPIC, 0, &records(0, 20))
        .await
        .expect("produce");
    let yaml = config(true);

    // SASL_SSL, trusting the cluster's CA.
    let env = MockEnv::from_secrets(
        &stack.sasl_ssl_bootstrap(),
        "SASL_SSL",
        Some(stack.ca_pem()),
        READER,
        WRITER,
    );
    let (source, dest) = clients(&yaml, &env);
    let mirror = spawn_kafka_to_kafka_with(source, dest).expect("spawn");
    wait_for_high_watermark(&admin, DEST_TOPIC, 0, 20, Duration::from_secs(60))
        .await
        .expect("the destination got the records over SASL_SSL");
    mirror.shutdown().await.expect("graceful shutdown");

    // The same config on SASL_PLAINTEXT, where the Secret has no CA.
    produce_records(&admin, SOURCE_TOPIC, 0, &records(20, 30))
        .await
        .expect("produce");
    let env = MockEnv::from_secrets(
        &stack.sasl_plaintext_bootstrap(),
        "SASL_PLAINTEXT",
        None,
        READER,
        WRITER,
    );
    let (source, dest) = clients(&yaml, &env);
    let mirror = spawn_kafka_to_kafka_with(source, dest).expect("spawn");
    wait_for_high_watermark(&admin, DEST_TOPIC, 0, 30, Duration::from_secs(60))
        .await
        .expect("the destination got the records over SASL_PLAINTEXT");
    mirror.shutdown().await.expect("graceful shutdown");

    let copied = drain_partition(&admin, DEST_TOPIC, 0, Duration::from_secs(30)).expect("drain");
    assert_eq!(copied.len(), 30);
    for (i, r) in copied.iter().enumerate() {
        assert_eq!(r.offset, i as i64);
        assert_eq!(r.key.as_deref(), Some(format!("k{i:03}").as_bytes()));
        assert_eq!(r.value.as_deref(), Some(format!("v{i:03}").as_bytes()));
    }

    let denials = stack.authorizer_denials().await.expect("authorizer log");
    assert!(
        denials.is_empty(),
        "the mirror asked for something it was not granted:\n{}",
        denials.join("\n")
    );
}

/// Run the mirror until it ends by itself; it must, with an error.
async fn refused(source: KafkaSourceConfig, dest: KafkaSinkConfig) -> String {
    let mirror = spawn_kafka_to_kafka_with(source, dest).expect("spawn");
    let ended = tokio::time::timeout(Duration::from_secs(90), mirror.wait_for_termination())
        .await
        .expect("the mirror kept running");
    format!(
        "{:#}",
        ended.expect_err("the mirror ended without an error")
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn is_refused_without_credentials_trust_or_grants() {
    init_tracing();
    let stack = secured_broker().await;
    let admin = stack.plaintext_bootstrap();
    produce_records(&admin, SOURCE_TOPIC, 0, &records(0, 5))
        .await
        .expect("produce");
    let ca = Some(stack.ca_pem());
    let tls = stack.sasl_ssl_bootstrap();
    let destination_empty = || {
        let admin = admin.clone();
        async move {
            let high = tokio::task::spawn_blocking(move || {
                mirror_kafka::fetch_high_watermark(
                    &admin.as_str().into(),
                    DEST_TOPIC,
                    0,
                    Duration::from_secs(10),
                )
            })
            .await
            .unwrap()
            .expect("destination high watermark");
            assert_eq!(high, 0, "a refused mirror wrote to the destination");
        }
    };

    // A config without security, against the SASL_SSL listener.
    let env = MockEnv::from_secrets(&tls, "SASL_SSL", ca, READER, WRITER);
    let (source, dest) = clients(&config(false), &env);
    let err = refused(source, dest).await;
    tracing::info!(%err, "no security");
    destination_empty().await;

    // SASL_SSL without the CA: the system's CAs don't know the broker's.
    let env = MockEnv::from_secrets(&tls, "SASL_SSL", None, READER, WRITER);
    let (source, dest) = clients(&config(true), &env);
    let err = refused(source, dest).await;
    tracing::info!(%err, "no CA");
    destination_empty().await;

    // A wrong password.
    let env = MockEnv::from_secrets(&tls, "SASL_SSL", ca, (READER.0, "wrong"), WRITER);
    let (source, dest) = clients(&config(true), &env);
    let err = refused(source, dest).await;
    tracing::info!(%err, "wrong password");
    assert!(
        err.contains("source denied: SASL authentication on")
            && err.contains(&format!("user {}", READER.0)),
        "{err}"
    );
    destination_empty().await;
    let log = stack.log().await.expect("broker log");
    assert!(
        log.contains("Authentication failed during authentication due to invalid credentials"),
        "the broker logged no failed authentication"
    );

    // Authenticated, without a grant on the source topic.
    let before = stack.authorizer_denials().await.expect("log").len();
    let env = MockEnv::from_secrets(&tls, "SASL_SSL", ca, NOBODY, WRITER);
    let (source, dest) = clients(&config(true), &env);
    let err = refused(source, dest).await;
    // A topic the credential may not describe is unknown to a watermark
    // query, and the topic's metadata says that it was refused.
    tracing::info!(%err, "no grant on the source");
    assert!(
        err.contains("source denied: topic site-a.ops on")
            && err.contains("Topic authorization failed"),
        "{err}"
    );
    destination_empty().await;
    let denials = stack.authorizer_denials().await.expect("log");
    assert!(
        denials[before..]
            .iter()
            .any(|d| d.contains(NOBODY.0) && d.contains(SOURCE_TOPIC)),
        "no denial of {} on {SOURCE_TOPIC}: {:?}",
        NOBODY.0,
        &denials[before..]
    );

    // Allowed to see the destination topic, not to write it.
    let before = denials.len();
    let env = MockEnv::from_secrets(&tls, "SASL_SSL", ca, READER, VIEWER);
    let (source, dest) = clients(&config(true), &env);
    let err = refused(source, dest).await;
    tracing::info!(%err, "no write grant on the destination");
    assert!(
        err.contains("destination denied: topic site-a.ops-copy on")
            && err.contains("authorization failed"),
        "{err}"
    );
    destination_empty().await;
    let denials = stack.authorizer_denials().await.expect("log");
    assert!(
        denials[before..].iter().any(|d| d.contains(VIEWER.0)
            && d.contains("operation = WRITE")
            && d.contains(DEST_TOPIC)),
        "no denial of Write to {DEST_TOPIC}: {:?}",
        &denials[before..]
    );
}

/// The mirror's group, committed and read back over TLS under the
/// reader's grant on the prefix `site-a.`, as `mirror-v3 run` does at
/// start and at every commit; a group outside the prefix is refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn commits_offsets_in_a_granted_group_only() {
    init_tracing();
    let stack = secured_broker().await;
    let admin = stack.plaintext_bootstrap();
    produce_records(&admin, SOURCE_TOPIC, 0, &records(0, 5))
        .await
        .expect("produce");
    let env = MockEnv::from_secrets(
        &stack.sasl_ssl_bootstrap(),
        "SASL_SSL",
        Some(stack.ca_pem()),
        READER,
        WRITER,
    );
    let (source_cfg, _) = clients(&config(true), &env);
    let conn = source_cfg.connection.clone();
    let committed = |group: &'static str| {
        let conn = conn.clone();
        async move {
            tokio::task::spawn_blocking(move || {
                mirror_kafka::fetch_committed_offset(
                    &conn,
                    group,
                    SOURCE_TOPIC,
                    0,
                    Duration::from_secs(15),
                )
            })
            .await
            .unwrap()
        }
    };
    // The broker creates its offsets topic at the first coordinator
    // lookup, and answers NotCoordinator until it has.
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let fresh = loop {
        match committed(GROUP).await {
            Err(e) if std::time::Instant::now() < deadline => {
                tracing::info!(%e, "waiting for the group coordinator");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            other => break other.expect("a granted group"),
        }
    };
    assert_eq!(fresh, None);

    let mut source = KafkaSource::open(source_cfg.clone()).expect("open");
    source.seek(0).await.expect("seek");
    source.commit_through(3).await.expect("stage");
    let handle = source.commit_handle();
    tokio::task::spawn_blocking(move || handle.commit_pending_sync())
        .await
        .unwrap()
        .expect("commit over SASL_SSL");
    assert_eq!(committed(GROUP).await.expect("read back"), Some(3));
    let mut reopened = KafkaSource::open(source_cfg).expect("reopen");
    assert_eq!(
        reopened
            .fetch_committed_offset()
            .await
            .expect("as the source"),
        Some(3)
    );
    drop((source, reopened));
    let denials = stack.authorizer_denials().await.expect("authorizer log");
    assert!(
        denials.is_empty(),
        "committing asked for something not granted:\n{}",
        denials.join("\n")
    );

    let err = committed("site-b.mirror-ops")
        .await
        .expect_err("a group outside the grant");
    tracing::info!(%err, "group outside the grant");
    let denials = stack.authorizer_denials().await.expect("authorizer log");
    assert!(
        denials
            .iter()
            .any(|d| d.contains(READER.0) && d.contains("site-b.mirror-ops")),
        "no denial of the group: {denials:?}"
    );

    // A credential that reads the group and may not describe the topic
    // is answered with an error for the partition, not with "no commit".
    stack
        .add_user(NO_TOPIC_DESCRIBE.0, NO_TOPIC_DESCRIBE.1)
        .await
        .expect("user");
    stack
        .allow(
            NO_TOPIC_DESCRIBE.0,
            &["Read"],
            &["--resource-pattern-type", "prefixed", "--group", "site-a."],
        )
        .await
        .expect("acl");
    let env = MockEnv::from_secrets(
        &stack.sasl_ssl_bootstrap(),
        "SASL_SSL",
        Some(stack.ca_pem()),
        NO_TOPIC_DESCRIBE,
        WRITER,
    );
    let (blind, _) = clients(&config(true), &env);
    let blind = blind.connection;
    let err = tokio::task::spawn_blocking(move || {
        mirror_kafka::fetch_committed_offset(
            &blind,
            GROUP,
            SOURCE_TOPIC,
            0,
            Duration::from_secs(15),
        )
    })
    .await
    .unwrap()
    .expect_err("a topic that may not be described");
    tracing::info!(%err, "committed offset of a topic not described");
    assert!(
        matches!(&err, mirror_kafka::KafkaError::Denied(m)
            if m.contains(&format!("topic {SOURCE_TOPIC} on"))),
        "{err:?}"
    );
}

/// The topic a backup is restored into, with a `Writer` credential.
const RESTORED_TOPIC: &str = "site-a.ops-restored";
/// The topic a backup is followed into, with a `ReadWrite` credential.
const FOLLOWED_TOPIC: &str = "site-a.ops-followed";
/// Writes the restored topic, and reads its configs.
const RESTORE_WRITER: (&str, &str) = ("site-a.ops-restored-writer", "restore-secret");
/// Reads and writes the followed topic; groups prefixed `site-a.`.
const FOLLOWER: (&str, &str) = ("site-a.ops-followed-rw", "follow-secret");

/// The target's connection as `restore`'s security flags build it:
/// `--security-protocol SASL_SSL --sasl-username-env RESTORE_USERNAME
/// --sasl-password-env RESTORE_PASSWORD --ca-pem-env RESTORE_CA_PEM`.
fn restore_target(stack: &SecuredKafkaStack, credential: (&str, &str)) -> KafkaConnection {
    let security = KafkaSecurity {
        protocol: SecurityProtocol::SaslSsl,
        sasl: Some(KafkaSasl {
            mechanism: Default::default(),
            username_env: "RESTORE_USERNAME".into(),
            password_env: "RESTORE_PASSWORD".into(),
        }),
        ca_pem_env: Some("RESTORE_CA_PEM".into()),
    };
    security.validate("the restore target").expect("valid");
    let env = MockEnv(HashMap::from([
        ("RESTORE_USERNAME".to_string(), credential.0.to_string()),
        ("RESTORE_PASSWORD".to_string(), credential.1.to_string()),
        ("RESTORE_CA_PEM".to_string(), stack.ca_pem().to_string()),
    ]));
    KafkaConnection::new(stack.sasl_ssl_bootstrap())
        .with_properties(security.client_properties(&env).expect("env"))
}

/// Wait until the backup in `dir` holds `records` records.
async fn backed_up(dir: &Path, records: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        let held = if dir.is_dir() {
            read_all_records(dir, Format::Parquet).unwrap().len()
        } else {
            0
        };
        if held == records {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the backup holds {held} of {records} records"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn chain_source(dir: &Path) -> ChainSource<FsStore> {
    ChainSource::open(ChainSourceConfig {
        location: dir.display().to_string(),
        store: Arc::new(FsStore::new(dir.to_path_buf())),
        format: Format::Parquet,
        keyring: None,
        source: BackupSource {
            topic: SOURCE_TOPIC.to_string(),
            partition: 0,
        },
        mode: OffsetMode::Preserve,
        chain_start: None,
        poll_interval: Duration::from_millis(100),
    })
    .await
    .unwrap()
}

/// `run_mirror` from the backup into `FOLLOWED_TOPIC`, as `restore
/// --follow` does, until the returned sender fires.
fn start_follow(
    source: ChainSource<FsStore>,
    target: KafkaConnection,
) -> (
    tokio::sync::oneshot::Sender<()>,
    tokio::task::JoinHandle<Result<(), mirror_core::MirrorError>>,
) {
    let sink = KafkaSink::open(KafkaSinkConfig::new(target, FOLLOWED_TOPIC, 0)).unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let run = tokio::spawn(mirror_core::run_mirror(source, sink, async move {
        let _ = stopped.await;
    }));
    (stop, run)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restores_with_a_writer_and_follows_with_read_write() {
    init_tracing();
    let stack = secured_broker().await;
    let admin = stack.plaintext_bootstrap();
    for topic in [RESTORED_TOPIC, FOLLOWED_TOPIC] {
        create_topic(&admin, topic, 1).await.expect("topic");
    }
    for (user, password) in [RESTORE_WRITER, FOLLOWER] {
        stack.add_user(user, password).await.expect("user");
    }
    stack
        .allow(
            RESTORE_WRITER.0,
            &["Write", "Describe", "DescribeConfigs"],
            &["--topic", RESTORED_TOPIC],
        )
        .await
        .expect("acl");
    stack
        .allow(
            FOLLOWER.0,
            &["Read", "Write", "Describe", "DescribeConfigs"],
            &["--topic", FOLLOWED_TOPIC],
        )
        .await
        .expect("acl");
    stack
        .allow(
            FOLLOWER.0,
            &["Read"],
            &["--resource-pattern-type", "prefixed", "--group", "site-a."],
        )
        .await
        .expect("acl");

    // A backup of the source, by a mirror on the administrator's
    // listener.
    produce_records(&admin, SOURCE_TOPIC, 0, &records(0, 20))
        .await
        .expect("produce");
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("ops").join("0");
    let backup = spawn_kafka_to_filesystem(FsMirrorSpec {
        source_bootstrap: admin.clone(),
        source_topic: SOURCE_TOPIC.to_string(),
        partition: 0,
        group_id: "mirror-e2e-backup".to_string(),
        root: root.path().to_path_buf(),
        destination_name: "ops".into(),
        format: Format::Parquet,
        compression: ParquetCompression::Zstd1,
        keys: ColumnType::Utf8,
        values: ColumnType::Utf8,
        compaction: None,
        cache: None,
        flush: FlushTriggers {
            max_time: Duration::from_millis(500),
            max_bytes: u64::MAX,
            max_offsets: 10,
            daily_at_utc_seconds: None,
        },
    })
    .expect("backup mirror");
    backed_up(&dir, 20).await;

    // Restore, as `restore` does without --follow.
    let store = FsStore::new(dir.clone());
    let names = store.list().await.expect("list");
    let chain = mirror_restore::plan_chain(&names, Format::Parquet, 0, None).expect("chain");
    let backup_source = BackupSource {
        topic: SOURCE_TOPIC.to_string(),
        partition: 0,
    };
    let reader = Reader {
        store: &store,
        format: Format::Parquet,
        keyring: None,
        source: &backup_source,
    };
    let summary = reader.verify(&chain).await.expect("verify");
    let mut producer = RestoreProducer::open(
        restore_target(&stack, RESTORE_WRITER),
        RESTORED_TOPIC,
        0,
        ColumnType::Utf8,
        ColumnType::Utf8,
    )
    .await
    .expect("the writer opens its topic, reading max.message.bytes");
    let report = mirror_restore::produce(
        &reader,
        &chain,
        &summary,
        OffsetMode::Preserve,
        &mut producer,
    )
    .await
    .expect("restore over SASL_SSL");
    assert_eq!(report.records, 20);
    let restored = drain_partition(&admin, RESTORED_TOPIC, 0, Duration::from_secs(30)).unwrap();
    let original = drain_partition(&admin, SOURCE_TOPIC, 0, Duration::from_secs(30)).unwrap();
    let pairs = |rs: &[mirror_e2e::kafka_helpers::DrainedRecord]| {
        rs.iter()
            .map(|r| (r.offset, r.key.clone(), r.value.clone()))
            .collect::<Vec<_>>()
    };
    assert_eq!(pairs(&restored), pairs(&original));

    // Follow, stop, and resume at the target's last record, which only
    // a credential that may read the topic, in a granted group, can.
    let follower = restore_target(&stack, FOLLOWER);
    let (stop, run) = start_follow(chain_source(&dir).await, follower.clone());
    wait_for_high_watermark(&admin, FOLLOWED_TOPIC, 0, 20, Duration::from_secs(60))
        .await
        .expect("followed");
    // A follower that already failed has dropped the receiver; its
    // error is in `run`.
    let _ = stop.send(());
    run.await.unwrap().expect("follow over SASL_SSL");
    produce_records(&admin, SOURCE_TOPIC, 0, &records(20, 30))
        .await
        .expect("produce");
    backed_up(&dir, 30).await;
    let mut source = chain_source(&dir).await;
    let conn = follower.clone();
    let last = tokio::task::spawn_blocking(move || {
        mirror_kafka::read_record_at(
            &conn,
            "site-a.restore-follow",
            FOLLOWED_TOPIC,
            0,
            19,
            Duration::from_secs(15),
        )
    })
    .await
    .unwrap()
    .expect("the follower reads the target's last record");
    source.check_resume(20, &last).await.expect("resumable");
    let (stop, run) = start_follow(source, follower);
    wait_for_high_watermark(&admin, FOLLOWED_TOPIC, 0, 30, Duration::from_secs(60))
        .await
        .expect("resumed");
    // A follower that already failed has dropped the receiver; its
    // error is in `run`.
    let _ = stop.send(());
    run.await.unwrap().expect("resumed follow");
    backup.shutdown().await.expect("backup shutdown");
    let followed = drain_partition(&admin, FOLLOWED_TOPIC, 0, Duration::from_secs(30)).unwrap();
    let original = drain_partition(&admin, SOURCE_TOPIC, 0, Duration::from_secs(30)).unwrap();
    assert_eq!(pairs(&followed), pairs(&original));

    let denials = stack.authorizer_denials().await.expect("authorizer log");
    assert!(
        denials.is_empty(),
        "restore asked for something not granted:\n{}",
        denials.join("\n")
    );

    // The writer may not read the topic: resuming with it is refused,
    // also in a group it is granted.
    stack
        .allow(
            RESTORE_WRITER.0,
            &["Read"],
            &["--resource-pattern-type", "prefixed", "--group", "site-a."],
        )
        .await
        .expect("acl");
    let conn = restore_target(&stack, RESTORE_WRITER);
    let err = tokio::task::spawn_blocking(move || {
        mirror_kafka::read_record_at(
            &conn,
            "site-a.restore-follow",
            RESTORED_TOPIC,
            0,
            19,
            Duration::from_secs(15),
        )
    })
    .await
    .unwrap()
    .expect_err("a writer reading");
    tracing::info!(%err, "a writer resuming");
    assert!(
        matches!(&err, mirror_kafka::KafkaError::Denied(m)
            if m.contains(&format!("topic {RESTORED_TOPIC} on"))),
        "a refusal is not a read that can be tried again: {err:?}"
    );
    let denials = stack.authorizer_denials().await.expect("authorizer log");
    assert!(
        denials.iter().any(|d| d.contains(RESTORE_WRITER.0)
            && d.contains("operation = READ")
            && d.contains(RESTORED_TOPIC)),
        "no denial of Read on {RESTORED_TOPIC}: {denials:?}"
    );
}

/// The broker creates its offsets topic at the first coordinator lookup,
/// and answers NotCoordinator until it has: look up the mirror's group as
/// the reader, which may.
async fn await_group_coordinator(stack: &SecuredKafkaStack) {
    let env = MockEnv::from_secrets(
        &stack.sasl_ssl_bootstrap(),
        "SASL_SSL",
        Some(stack.ca_pem()),
        READER,
        WRITER,
    );
    let (source, _) = clients(&config(true), &env);
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        let conn = source.connection.clone();
        let asked = tokio::task::spawn_blocking(move || {
            mirror_kafka::fetch_committed_offset(
                &conn,
                GROUP,
                SOURCE_TOPIC,
                0,
                Duration::from_secs(15),
            )
        })
        .await
        .unwrap();
        match asked {
            Ok(_) => return,
            Err(e) if std::time::Instant::now() < deadline => {
                tracing::info!(%e, "waiting for the group coordinator");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            Err(e) => panic!("no group coordinator: {e}"),
        }
    }
}

/// `mirror-v3 run`, with the env a deployment gets, in a blocking task.
async fn run_binary(
    yaml: String,
    env: &MockEnv,
    wait: Duration,
    done: impl Fn(&str) -> bool + Send + 'static,
) -> mirror_e2e::binary::Run {
    let env: Vec<(String, String)> = env.0.clone().into_iter().collect();
    tokio::task::spawn_blocking(move || {
        mirror_e2e::binary::run_mirror_v3_until(&yaml, &env, wait, done)
    })
    .await
    .unwrap()
    .expect("run mirror-v3")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_process_ends_with_what_was_denied_and_goes_on_when_the_broker_is_away() {
    init_tracing();
    let stack = secured_broker().await;
    let admin = stack.plaintext_bootstrap();
    produce_records(&admin, SOURCE_TOPIC, 0, &records(0, 5))
        .await
        .expect("produce");
    for (user, password) in [NO_TOPIC_READ, NO_GROUP_READ] {
        stack.add_user(user, password).await.expect("user");
    }
    stack
        .allow(NO_TOPIC_READ.0, &["Describe"], &["--topic", SOURCE_TOPIC])
        .await
        .expect("acl");
    stack
        .allow(
            NO_TOPIC_READ.0,
            &["Read"],
            &["--resource-pattern-type", "prefixed", "--group", "site-a."],
        )
        .await
        .expect("acl");
    stack
        .allow(
            NO_GROUP_READ.0,
            &["Read", "Describe"],
            &["--topic", SOURCE_TOPIC],
        )
        .await
        .expect("acl");
    await_group_coordinator(&stack).await;
    let ca = Some(stack.ca_pem());
    let tls = stack.sasl_ssl_bootstrap();
    let yaml = config(true);
    let wait = Duration::from_secs(90);
    let never = |_: &str| false;
    let destination_empty = || {
        let admin = admin.clone();
        async move {
            let high = tokio::task::spawn_blocking(move || {
                mirror_kafka::fetch_high_watermark(
                    &admin.as_str().into(),
                    DEST_TOPIC,
                    0,
                    Duration::from_secs(10),
                )
            })
            .await
            .unwrap()
            .expect("destination high watermark");
            assert_eq!(high, 0, "a refused mirror wrote to the destination");
        }
    };

    // A source credential that may not read the topic.
    let env = MockEnv::from_secrets(&tls, "SASL_SSL", ca, NO_TOPIC_READ, WRITER);
    let run = run_binary(yaml.clone(), &env, wait, never).await;
    tracing::info!(elapsed = ?run.elapsed, failure = run.failure(), "no READ on the topic");
    assert!(run.exited_with_error(), "{:?}\n{}", run.status, run.stderr);
    assert!(
        run.stderr.contains("mirror ops")
            && run.stderr.contains("source denied: topic site-a.ops on")
            && run.stderr.contains(&format!("user {}", NO_TOPIC_READ.0))
            && run.stderr.contains("Topic authorization failed"),
        "{}",
        run.stderr
    );
    assert!(
        !run.stderr.contains(NO_TOPIC_READ.1),
        "the password is logged"
    );
    destination_empty().await;

    // A source credential that may not read the group: the broker
    // refuses the group's coordinator, and the run ends then, not when
    // the committed-offset query's 10 s timeout is out.
    let env = MockEnv::from_secrets(&tls, "SASL_SSL", ca, NO_GROUP_READ, WRITER);
    let run = run_binary(yaml.clone(), &env, wait, never).await;
    tracing::info!(elapsed = ?run.elapsed, failure = run.failure(), "no READ on the group");
    assert!(run.exited_with_error(), "{:?}\n{}", run.status, run.stderr);
    assert!(
        run.stderr.contains("mirror ops")
            && run
                .stderr
                .contains(&format!("source denied: consumer group {GROUP} on"))
            && run.stderr.contains("Group authorization failed"),
        "{}",
        run.stderr
    );
    assert!(
        run.elapsed < Duration::from_secs(8),
        "the group denial took {:?}: it waited for a timeout",
        run.elapsed
    );
    destination_empty().await;

    // A wrong password.
    let env = MockEnv::from_secrets(&tls, "SASL_SSL", ca, (READER.0, "not-the-password"), WRITER);
    let run = run_binary(yaml.clone(), &env, wait, never).await;
    tracing::info!(elapsed = ?run.elapsed, failure = run.failure(), "wrong password");
    assert!(run.exited_with_error(), "{:?}\n{}", run.status, run.stderr);
    assert!(
        run.stderr.contains("mirror ops")
            && run.stderr.contains("source denied: SASL authentication on")
            && run.stderr.contains(&format!("user {}", READER.0)),
        "{}",
        run.stderr
    );
    assert!(
        !run.stderr.contains("not-the-password"),
        "the password is logged"
    );
    destination_empty().await;

    // A destination credential that may not write the topic.
    let env = MockEnv::from_secrets(&tls, "SASL_SSL", ca, READER, VIEWER);
    let run = run_binary(yaml.clone(), &env, wait, never).await;
    tracing::info!(elapsed = ?run.elapsed, failure = run.failure(), "no WRITE on the destination topic");
    assert!(run.exited_with_error(), "{:?}\n{}", run.status, run.stderr);
    assert!(
        run.stderr.contains("mirror ops")
            && run.stderr.contains("destination denied")
            && run.stderr.contains(&format!("topic {DEST_TOPIC} on")),
        "{}",
        run.stderr
    );
    destination_empty().await;

    // A destination that is merely out of reach (nothing listens): the
    // mirror, which has no cache and no notify, is opened again in the
    // process, and the process does not end.
    let env = MockEnv::from_secrets(&tls, "SASL_SSL", ca, READER, WRITER);
    let unreachable = yaml.replacen(
        "type: kafka\n        bootstrap-servers: ${KAFKA_BOOTSTRAP}",
        "type: kafka\n        bootstrap-servers: localhost:1",
        1,
    );
    assert_ne!(
        unreachable, yaml,
        "the destination's bootstrap was replaced"
    );
    let run = run_binary(unreachable, &env, Duration::from_secs(90), |log| {
        log.contains("is opened again in this process")
    })
    .await;
    tracing::info!(elapsed = ?run.elapsed, failure = run.failure(), "destination out of reach");
    assert!(
        run.status.is_none(),
        "the process ended: {:?}\n{}",
        run.status,
        run.stderr
    );
    assert!(
        run.stderr.contains("is opened again in this process"),
        "{}",
        run.stderr
    );
    assert!(
        !run.stderr.contains("denied"),
        "an unreachable broker is not a denial:\n{}",
        run.stderr
    );
}

/// Writes the topic a backup is restored into, and may not read its configs.
const RESTORE_NO_CONFIGS: (&str, &str) = ("site-a.ops-restored-no-configs", "no-configs-secret");
/// Writes the followed topic and reads groups, and may not read the topic.
const FOLLOW_NO_READ: (&str, &str) = ("site-a.ops-follow-no-read", "follow-no-read-secret");

/// `restore`'s target against refusals: the producer's open reads the
/// topic's config, and a follow resumes by reading the target's last
/// record. Both end with what was denied, in the library (as `Denied`,
/// which `restore --follow` never retries) and in the process (which
/// exits non-zero, where a transient failure would be retried for ever).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restore_ends_with_what_was_denied() {
    init_tracing();
    let stack = secured_broker().await;
    let admin = stack.plaintext_bootstrap();
    for topic in [RESTORED_TOPIC, FOLLOWED_TOPIC] {
        create_topic(&admin, topic, 1).await.expect("topic");
    }
    for (user, password) in [RESTORE_WRITER, RESTORE_NO_CONFIGS, FOLLOWER, FOLLOW_NO_READ] {
        stack.add_user(user, password).await.expect("user");
    }
    let groups = ["--resource-pattern-type", "prefixed", "--group", "site-a."];
    stack
        .allow(
            RESTORE_WRITER.0,
            &["Write", "Describe", "DescribeConfigs"],
            &["--topic", RESTORED_TOPIC],
        )
        .await
        .expect("acl");
    stack
        .allow(
            RESTORE_NO_CONFIGS.0,
            &["Write", "Describe"],
            &["--topic", RESTORED_TOPIC],
        )
        .await
        .expect("acl");
    stack
        .allow(
            FOLLOW_NO_READ.0,
            &["Write", "Describe", "DescribeConfigs"],
            &["--topic", FOLLOWED_TOPIC],
        )
        .await
        .expect("acl");
    stack
        .allow(FOLLOW_NO_READ.0, &["Read"], &groups)
        .await
        .expect("acl");

    // The producer reads the topic's config when it opens.
    let open = |conn: KafkaConnection| async move {
        RestoreProducer::open(conn, RESTORED_TOPIC, 0, ColumnType::Utf8, ColumnType::Utf8)
            .await
            .err()
            .expect("the open was refused")
    };
    let started = std::time::Instant::now();
    let err = open(restore_target(
        &stack,
        (RESTORE_WRITER.0, "not-the-password"),
    ))
    .await;
    tracing::info!(%err, elapsed = ?started.elapsed(), "restore with a wrong password");
    assert!(
        matches!(&err, mirror_kafka::KafkaError::Denied(m)
            if m.contains("SASL authentication on") && m.contains(RESTORE_WRITER.0)),
        "{err:?}"
    );
    assert!(!err.to_string().contains("not-the-password"));
    let err = open(restore_target(&stack, RESTORE_NO_CONFIGS)).await;
    tracing::info!(%err, "restore without DescribeConfigs");
    assert!(
        matches!(&err, mirror_kafka::KafkaError::Denied(m)
            if m.contains(&format!("topic {RESTORED_TOPIC} on"))),
        "{err:?}"
    );

    // Resuming reads the target's last record.
    let read_last = |conn: KafkaConnection| async move {
        tokio::task::spawn_blocking(move || {
            mirror_kafka::read_record_at(
                &conn,
                "site-a.restore-follow",
                FOLLOWED_TOPIC,
                0,
                2,
                Duration::from_secs(15),
            )
        })
        .await
        .unwrap()
        .expect_err("the read was refused")
    };
    let err = read_last(restore_target(&stack, (FOLLOWER.0, "not-the-password"))).await;
    tracing::info!(%err, "resuming with a wrong password");
    assert!(
        matches!(&err, mirror_kafka::KafkaError::Denied(m) if m.contains("SASL authentication on")),
        "{err:?}"
    );

    // `restore --follow`, as a process, into a target that has records.
    produce_records(&admin, SOURCE_TOPIC, 0, &records(0, 3))
        .await
        .expect("produce");
    produce_records(&admin, FOLLOWED_TOPIC, 0, &records(0, 3))
        .await
        .expect("produce");
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("ops").join("0");
    let backup = spawn_kafka_to_filesystem(FsMirrorSpec {
        source_bootstrap: admin.clone(),
        source_topic: SOURCE_TOPIC.to_string(),
        partition: 0,
        group_id: "mirror-e2e-backup".to_string(),
        root: root.path().to_path_buf(),
        destination_name: "ops".into(),
        format: Format::Parquet,
        compression: ParquetCompression::Zstd1,
        keys: ColumnType::Utf8,
        values: ColumnType::Utf8,
        compaction: None,
        cache: None,
        flush: FlushTriggers {
            max_time: Duration::from_millis(500),
            max_bytes: u64::MAX,
            max_offsets: 10,
            daily_at_utc_seconds: None,
        },
    })
    .expect("backup mirror");
    backed_up(&dir, 3).await;
    backup.shutdown().await.expect("backup shutdown");
    let yaml = format!(
        r#"
mirrors:
  - name: ops-backup
    source: {{ bootstrap-servers: "localhost:1" }}
    topic: {SOURCE_TOPIC}
    partition: 0
    destinations:
      - type: filesystem
        name: ops
        root: {}
    format: parquet
    flush: {{ max-time-ms: 60000, max-bytes: 1048576, max-offsets: 10 }}
"#,
        root.path().display()
    );
    let args: Vec<String> = [
        "--mirror",
        "ops-backup",
        "--offsets",
        "preserve",
        "--bootstrap-servers",
        &stack.sasl_ssl_bootstrap(),
        "--topic",
        FOLLOWED_TOPIC,
        "--follow",
        "--group-id",
        "site-a.restore-follow",
        "--security-protocol",
        "SASL_SSL",
        "--sasl-username-env",
        "RESTORE_USERNAME",
        "--sasl-password-env",
        "RESTORE_PASSWORD",
        "--ca-pem-env",
        "RESTORE_CA_PEM",
    ]
    .iter()
    .map(|a| a.to_string())
    .collect();
    for (credential, expected, case) in [
        (
            (FOLLOWER.0, "not-the-password"),
            "SASL authentication on".to_string(),
            "a wrong password",
        ),
        (
            FOLLOW_NO_READ,
            format!("topic {FOLLOWED_TOPIC} on"),
            "no READ on the target topic",
        ),
    ] {
        let env = vec![
            ("RESTORE_USERNAME".to_string(), credential.0.to_string()),
            ("RESTORE_PASSWORD".to_string(), credential.1.to_string()),
            ("RESTORE_CA_PEM".to_string(), stack.ca_pem().to_string()),
        ];
        let (yaml, args) = (yaml.clone(), args.clone());
        let run = tokio::task::spawn_blocking(move || {
            mirror_e2e::binary::run_with_config(
                &["restore"],
                &args,
                &yaml,
                &env,
                Duration::from_secs(60),
                |_| false,
            )
        })
        .await
        .unwrap()
        .expect("run restore");
        tracing::info!(elapsed = ?run.elapsed, case, "restore --follow");
        assert!(
            run.exited_with_error(),
            "{case}: {:?}\n{}",
            run.status,
            run.stderr
        );
        assert!(
            run.stderr.contains("denied") && run.stderr.contains(&expected),
            "{case}:\n{}",
            run.stderr
        );
        assert!(!run.stderr.contains(credential.1), "the password is logged");
    }
}
