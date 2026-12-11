//! An Apache Kafka broker where clients authenticate with SCRAM-SHA-512
//! and every request is authorized by ACL (`StandardAuthorizer`).
//!
//! Listeners, each mapped to a host port and advertised as
//! `localhost:<port>`:
//!
//! - `CLIENT`: `SASL_SSL`, with a certificate for `localhost` from a CA
//!   the container makes when it starts ([`SecuredKafkaStack::ca_pem`]).
//! - `DEV`: `SASL_PLAINTEXT`, as a cluster without TLS has it.
//! - `PLAINTEXT`: no authentication, a super user; for fixtures (topics,
//!   records) and for reading what the mirror wrote.
//! - `ADMIN`: as `PLAINTEXT`, for the broker's tools inside the
//!   container; not mapped.
//!
//! Users and ACLs are made with the broker's own tools inside the
//! container, as an administrator would with `kubectl exec`.

use std::time::Duration;

use anyhow::{bail, Context, Result};
use testcontainers::core::{ContainerPort, ExecCommand, WaitFor};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, GenericImage, ImageExt};

const KAFKA_IMAGE: &str = "docker.io/apache/kafka";
const KAFKA_TAG: &str =
    "4.4.0@sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f";

/// Makes a CA and a broker certificate for `localhost` signed by it,
/// then starts the image's own entrypoint. The key store is the key
/// followed by the chain, PEM (PKCS#8 key), as cert-manager's
/// `tls-combined.pem` is.
const START: &str = r#"set -e
mkdir -p /tmp/tls && cd /tmp/tls
openssl req -x509 -newkey rsa:2048 -nodes -keyout ca.key -out ca.crt -days 2 -subj '/CN=mirror-e2e CA' 2>/dev/null
openssl req -newkey rsa:2048 -nodes -keyout broker.key -out broker.csr -subj '/CN=kafka' 2>/dev/null
printf 'subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\nkeyUsage=digitalSignature,keyEncipherment\n' > ext.cnf
openssl x509 -req -in broker.csr -CA ca.crt -CAkey ca.key -set_serial 0x$(openssl rand -hex 8) -days 2 -extfile ext.cnf -out broker.crt 2>/dev/null
cat broker.key broker.crt ca.crt > tls-combined.pem
exec /__cacert_entrypoint.sh /etc/kafka/docker/run
"#;

const JAAS: &str = "org.apache.kafka.common.security.scram.ScramLoginModule required;";

pub struct SecuredKafkaStack {
    container: ContainerAsync<GenericImage>,
    plaintext_port: u16,
    sasl_ssl_port: u16,
    sasl_plaintext_port: u16,
    ca_pem: String,
}

impl SecuredKafkaStack {
    pub async fn start() -> Result<Self> {
        let plaintext_port = portpicker::pick_unused_port().context("no free port")?;
        let sasl_ssl_port = portpicker::pick_unused_port().context("no free port")?;
        let sasl_plaintext_port = portpicker::pick_unused_port().context("no free port")?;
        let container = GenericImage::new(KAFKA_IMAGE, KAFKA_TAG)
            .with_entrypoint("bash")
            .with_wait_for(WaitFor::message_on_stdout("Kafka Server started"))
            .with_cmd(["-c", START])
            .with_env_var("CLUSTER_ID", "mirror-e2e-secured-0")
            .with_env_var("KAFKA_NODE_ID", "1")
            .with_env_var("KAFKA_PROCESS_ROLES", "broker,controller")
            .with_env_var("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
            .with_env_var("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
            .with_env_var(
                "KAFKA_LISTENERS",
                "PLAINTEXT://:9092,CONTROLLER://:9093,ADMIN://:9094,CLIENT://:9095,DEV://:9096",
            )
            .with_env_var(
                "KAFKA_ADVERTISED_LISTENERS",
                format!(
                    "PLAINTEXT://localhost:{plaintext_port},ADMIN://localhost:9094,\
                     CLIENT://localhost:{sasl_ssl_port},DEV://localhost:{sasl_plaintext_port}"
                ),
            )
            .with_env_var(
                "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
                "PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT,ADMIN:PLAINTEXT,CLIENT:SASL_SSL,DEV:SASL_PLAINTEXT",
            )
            .with_env_var("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT")
            .with_env_var("KAFKA_SASL_ENABLED_MECHANISMS", "SCRAM-SHA-512")
            .with_env_var(
                "KAFKA_LISTENER_NAME_CLIENT_SCRAM___SHA___512_SASL_JAAS_CONFIG",
                JAAS,
            )
            .with_env_var(
                "KAFKA_LISTENER_NAME_DEV_SCRAM___SHA___512_SASL_JAAS_CONFIG",
                JAAS,
            )
            .with_env_var("KAFKA_LISTENER_NAME_CLIENT_SSL_KEYSTORE_TYPE", "PEM")
            .with_env_var(
                "KAFKA_LISTENER_NAME_CLIENT_SSL_KEYSTORE_LOCATION",
                "/tmp/tls/tls-combined.pem",
            )
            .with_env_var(
                "KAFKA_AUTHORIZER_CLASS_NAME",
                "org.apache.kafka.metadata.authorizer.StandardAuthorizer",
            )
            .with_env_var("KAFKA_SUPER_USERS", "User:ANONYMOUS")
            .with_env_var("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")
            .with_env_var("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
            .with_env_var("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
            .with_env_var(
                "KAFKA_SHARE_COORDINATOR_STATE_TOPIC_REPLICATION_FACTOR",
                "1",
            )
            .with_env_var("KAFKA_SHARE_COORDINATOR_STATE_TOPIC_MIN_ISR", "1")
            .with_env_var("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
            .with_env_var("KAFKA_HEAP_OPTS", "-Xmx512m -Xms512m")
            .with_mapped_port(plaintext_port, ContainerPort::Tcp(9092))
            .with_mapped_port(sasl_ssl_port, ContainerPort::Tcp(9095))
            .with_mapped_port(sasl_plaintext_port, ContainerPort::Tcp(9096))
            .with_startup_timeout(Duration::from_secs(120))
            .start()
            .await
            .context("starting the secured kafka container")?;
        let mut stack = Self {
            container,
            plaintext_port,
            sasl_ssl_port,
            sasl_plaintext_port,
            ca_pem: String::new(),
        };
        stack.ca_pem = stack.exec(&["cat", "/tmp/tls/ca.crt"]).await?;
        Ok(stack)
    }

    /// The super user's listener, for fixtures.
    pub fn plaintext_bootstrap(&self) -> String {
        format!("localhost:{}", self.plaintext_port)
    }

    /// `SASL_SSL`.
    pub fn sasl_ssl_bootstrap(&self) -> String {
        format!("localhost:{}", self.sasl_ssl_port)
    }

    /// `SASL_PLAINTEXT`.
    pub fn sasl_plaintext_bootstrap(&self) -> String {
        format!("localhost:{}", self.sasl_plaintext_port)
    }

    /// The CA that signed the broker's certificate, PEM.
    pub fn ca_pem(&self) -> &str {
        &self.ca_pem
    }

    /// A SCRAM-SHA-512 credential for `user`.
    pub async fn add_user(&self, user: &str, password: &str) -> Result<()> {
        let config = format!("SCRAM-SHA-512=[iterations=8192,password={password}]");
        self.tool(&[
            "kafka-configs.sh",
            "--alter",
            "--add-config",
            &config,
            "--entity-type",
            "users",
            "--entity-name",
            user,
        ])
        .await
        .map(|_| ())
    }

    /// Allow `user` the `operations` on `resource`, such as
    /// `["--topic", "t"]` or `["--resource-pattern-type", "prefixed", "--group", "g."]`.
    pub async fn allow(&self, user: &str, operations: &[&str], resource: &[&str]) -> Result<()> {
        let principal = format!("User:{user}");
        let mut args = vec!["kafka-acls.sh", "--add", "--allow-principal", &principal];
        for op in operations {
            args.extend(["--operation", op]);
        }
        args.extend(resource);
        self.tool(&args).await.map(|_| ())
    }

    /// The broker's log so far.
    pub async fn log(&self) -> Result<String> {
        let out = self.container.stdout_to_vec().await?;
        Ok(String::from_utf8_lossy(&out).into_owned())
    }

    /// The authorizer's denials so far, one line each, oldest first: the
    /// image rotates its log every hour.
    pub async fn authorizer_denials(&self) -> Result<Vec<String>> {
        let log = self
            .exec(&[
                "bash",
                "-c",
                "cat $(ls -tr /opt/kafka/logs/kafka-authorizer.log* 2>/dev/null) 2>/dev/null || true",
            ])
            .await?;
        Ok(log
            .lines()
            .filter(|l| l.contains("is Denied"))
            .map(str::to_string)
            .collect())
    }

    /// A tool from the broker's `bin/`, against its `ADMIN` listener, as
    /// the super user.
    async fn tool(&self, args: &[&str]) -> Result<String> {
        let mut cmd = vec![
            format!("/opt/kafka/bin/{}", args[0]),
            "--bootstrap-server".to_string(),
            "localhost:9094".to_string(),
        ];
        cmd.extend(args[1..].iter().map(|s| s.to_string()));
        let refs: Vec<&str> = cmd.iter().map(String::as_str).collect();
        self.exec(&refs).await
    }

    async fn exec(&self, cmd: &[&str]) -> Result<String> {
        let mut result = self
            .container
            .exec(ExecCommand::new(cmd.iter().map(|s| s.to_string())))
            .await
            .with_context(|| format!("exec {cmd:?}"))?;
        let stdout = result.stdout_to_vec().await?;
        let stderr = result.stderr_to_vec().await?;
        // The exit code can lag behind the end of the output.
        let mut code = result.exit_code().await?;
        for _ in 0..50 {
            if code.is_some() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            code = result.exit_code().await?;
        }
        if code != Some(0) {
            bail!(
                "{cmd:?} exited {code:?}: {}",
                String::from_utf8_lossy(&stderr)
            );
        }
        Ok(String::from_utf8_lossy(&stdout).into_owned())
    }
}
