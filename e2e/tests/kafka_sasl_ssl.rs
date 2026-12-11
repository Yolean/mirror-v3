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

use std::collections::HashMap;
use std::time::Duration;

use mirror_config::envsubst::Env;
use mirror_config::Destination;
use mirror_e2e::kafka_helpers::{
    create_topic, drain_partition, produce_records, wait_for_high_watermark,
};
use mirror_e2e::mirror_runner::spawn_kafka_to_kafka_with;
use mirror_e2e::secured_kafka::SecuredKafkaStack;
use mirror_kafka::{KafkaConnection, KafkaSinkConfig, KafkaSourceConfig};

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
    // A topic the credential may not describe is unknown to it.
    tracing::info!(%err, "no grant on the source");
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
    assert!(err.contains("authorization failed"), "{err}");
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
