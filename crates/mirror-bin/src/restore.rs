//! `mirror-v3 restore`: read one mirror's blob backup back into a Kafka
//! topic, or only verify that it is complete.
//!
//! The backup is named by the config the mirror runs with (`--mirror`,
//! and `--destination` when it has more than one): its directory,
//! format, encryption keys-dir and reading identity are the
//! destination's own. The verify pass always runs first and reads every
//! object, so a restore that cannot complete fails before it produces
//! anything.
//!
//! With `--follow` the backup is a mirror's source instead: the records
//! are produced through the Kafka destination, gate and all, from the
//! target's high watermark on, and objects the backup's mirror adds are
//! produced as they appear, until SIGTERM or SIGINT.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, bail, Context, Result};
use mirror_config::{
    Destination, Encryption, KafkaSasl, KafkaSecurity, Mirror, SaslMechanism, SecurityProtocol,
};
use mirror_core::Sink;
use mirror_envelope::Keyring;
use mirror_fs::blob::BlobStore;
use mirror_kafka::{KafkaConnection, KafkaSink, KafkaSinkConfig, RestoreProducer, TimestampMode};
use mirror_restore::{
    check_keys, plan_chain, plan_floor_chain, BackupSource, BackupSummary, ChainObject,
    ChainSource, ChainSourceConfig, OffsetMode, Reader,
};

/// `--offsets`: required, so that the choice is written out.
#[derive(Copy, Clone, Debug, clap::ValueEnum)]
pub enum OffsetsArg {
    /// Every record at its original offset; the backup must start at 0
    /// and have no offset holes.
    Preserve,
    /// Records at 0, 1, 2, ... in their original order; holes close up.
    Renumber,
}

impl From<OffsetsArg> for OffsetMode {
    fn from(a: OffsetsArg) -> Self {
        match a {
            OffsetsArg::Preserve => OffsetMode::Preserve,
            OffsetsArg::Renumber => OffsetMode::Renumber,
        }
    }
}

pub struct RestoreArgs {
    pub config: PathBuf,
    pub mirror: String,
    pub destination: Option<String>,
    pub offsets: OffsetsArg,
    /// `None`: from the backup's floor.
    pub chain_start: Option<u64>,
    /// `None`: verify only.
    pub target: Option<Target>,
    /// `Some(poll interval)`: follow the backup into the target.
    pub follow: Option<Duration>,
}

pub struct Target {
    pub connection: KafkaConnection,
    pub topic: String,
    /// The group of the one read of the target's last record, when
    /// `--follow` resumes.
    pub group_id: String,
}

/// The consumer group named when `--follow` reads the target's last
/// record, without `--group-id`.
pub const DEFAULT_READ_GROUP: &str = "mirror-v3-read-record-noop";

/// `security` of the target, as flags with the config's names. The
/// secrets are named by the variables that hold them, as in the config,
/// so no flag carries one.
#[derive(clap::Args, Debug, Default, Clone)]
pub struct TargetSecurityArgs {
    /// The target's `security.protocol`: PLAINTEXT, SSL, SASL_PLAINTEXT
    /// or SASL_SSL. Omitted: PLAINTEXT, and no other security flag.
    #[arg(
        long = "security-protocol",
        value_name = "PROTOCOL",
        conflicts_with = "verify_only"
    )]
    pub protocol: Option<SecurityProtocol>,
    /// `security.sasl.mechanism`: SCRAM-SHA-512 (default), SCRAM-SHA-256
    /// or PLAIN.
    #[arg(
        long = "sasl-mechanism",
        value_name = "MECHANISM",
        requires = "sasl_username_env"
    )]
    pub sasl_mechanism: Option<SaslMechanism>,
    /// `security.sasl.username-env`: the variable holding the user name.
    #[arg(
        long = "sasl-username-env",
        value_name = "VAR",
        requires = "sasl_password_env",
        conflicts_with = "verify_only"
    )]
    pub sasl_username_env: Option<String>,
    /// `security.sasl.password-env`: the variable holding the password.
    #[arg(
        long = "sasl-password-env",
        value_name = "VAR",
        requires = "sasl_username_env"
    )]
    pub sasl_password_env: Option<String>,
    /// `security.ca-pem-env`: the variable holding the CA certificates to
    /// trust, PEM; unset or empty: the system's.
    #[arg(
        long = "ca-pem-env",
        value_name = "VAR",
        conflicts_with = "verify_only"
    )]
    pub ca_pem_env: Option<String>,
}

impl TargetSecurityArgs {
    /// The flags as a config `security` block, held to the config's
    /// rules. `None`: no security flag.
    pub fn security(&self) -> Result<Option<KafkaSecurity>> {
        let sasl = match (&self.sasl_username_env, &self.sasl_password_env) {
            (Some(username_env), Some(password_env)) => Some(KafkaSasl {
                mechanism: self.sasl_mechanism.unwrap_or_default(),
                username_env: username_env.clone(),
                password_env: password_env.clone(),
            }),
            _ => None,
        };
        let Some(protocol) = self.protocol else {
            if sasl.is_some() || self.ca_pem_env.is_some() {
                bail!("--security-protocol is required with the other security flags");
            }
            return Ok(None);
        };
        match (protocol.sasl(), sasl.is_some()) {
            (true, false) => bail!(
                "--security-protocol {} needs --sasl-username-env and --sasl-password-env",
                protocol.as_str()
            ),
            (false, true) => bail!(
                "--security-protocol {} does not authenticate with SASL: drop the --sasl-* flags",
                protocol.as_str()
            ),
            _ => {}
        }
        let security = KafkaSecurity {
            protocol,
            sasl,
            ca_pem_env: self.ca_pem_env.clone(),
        };
        security
            .validate("the restore target")
            .map_err(|e| match e {
                mirror_config::LoadError::Validation(m) => anyhow!(m),
                other => anyhow!(other),
            })?;
        Ok(Some(security))
    }
}

/// The target's connection: `bootstrap_servers` and the security flags,
/// with the secrets from `env`.
pub fn target_connection(
    bootstrap_servers: String,
    security: &TargetSecurityArgs,
    env: &dyn mirror_config::envsubst::Env,
) -> Result<KafkaConnection> {
    let props = match security.security()? {
        Some(s) => s
            .client_properties(env)
            .context("the restore target's security")?,
        None => Vec::new(),
    };
    Ok(KafkaConnection::new(bootstrap_servers).with_properties(props))
}

pub async fn run_restore(args: RestoreArgs) -> Result<()> {
    let cfg = mirror_config::load_from_path(&args.config)
        .with_context(|| format!("loading {}", args.config.display()))?;
    let mirror = cfg
        .mirrors
        .iter()
        .find(|m| m.name == args.mirror)
        .ok_or_else(|| {
            let names: Vec<&str> = cfg.mirrors.iter().map(|m| m.name.as_str()).collect();
            anyhow!(
                "{} has no mirror {:?} (it has {names:?})",
                args.config.display(),
                args.mirror
            )
        })?;
    if mirror.compaction.is_some() {
        bail!(
            "mirror {:?} has `compaction: log`: its objects are snapshots of the latest value \
             per key, not the topic's records; restore reads append-mode backups",
            mirror.name
        );
    }
    let destination = pick_destination(mirror, args.destination.as_deref())?;
    let dest_name = destination.effective_name(&mirror.name);
    let params = super::resolve_blob_params(mirror)?;
    let source = BackupSource {
        topic: mirror.topic.clone(),
        partition: i32::try_from(mirror.partition)
            .with_context(|| format!("mirror {:?}: partition", mirror.name))?,
    };
    let backup = Backup {
        mirror,
        dest_name: &dest_name,
        format: params.format,
        chain_start: args.chain_start,
        mode: args.offsets.into(),
        source: &source,
    };
    match destination {
        Destination::Filesystem(fs) => {
            let dir = mirror_fs::naming::partition_dir(&fs.root, &dest_name, mirror.partition);
            // The filesystem mirror creates the directory when it opens: one
            // that does not exist is a wrong root or a mirror that never ran.
            if !dir.is_dir() {
                bail!("the backup directory {} does not exist", dir.display());
            }
            let location = dir.display().to_string();
            let store = mirror_fs::FsStore::new(dir);
            backup
                .dispatch(store, &location, None, args.target, args.follow)
                .await
        }
        Destination::S3(s3) => {
            let read = super::s3_store(s3, &s3.credentials.read)?;
            let root = s3.prefix.as_deref().map(object_store::path::Path::from);
            let prefix = mirror_s3::partition_prefix(root.as_ref(), &dest_name, mirror.partition);
            let location = format!("s3://{}/{prefix}", s3.bucket);
            let keyring = match &s3.encryption {
                Encryption::None(_) => None,
                Encryption::ParquetKeys(k) => Some(
                    Keyring::load(&k.keys_dir)
                        .with_context(|| format!("S3 destination bucket {}", s3.bucket))?,
                ),
            };
            let store = mirror_s3::S3Store::read_only(read, prefix);
            backup
                .dispatch(store, &location, keyring, args.target, args.follow)
                .await
        }
        Destination::Kafka(_) => unreachable!("pick_destination returns blob destinations"),
    }
}

/// The blob destination to read: the one named, or the mirror's only
/// destination.
pub(crate) fn pick_destination<'a>(
    mirror: &'a Mirror,
    name: Option<&str>,
) -> Result<&'a Destination> {
    let dest = match name {
        Some(name) => mirror
            .destinations
            .iter()
            .find(|d| d.effective_name(&mirror.name) == name)
            .ok_or_else(|| {
                anyhow!(
                    "mirror {:?} has no destination {name:?} (it has {:?})",
                    mirror.name,
                    destination_names(mirror)
                )
            })?,
        None => match mirror.destinations.as_slice() {
            [only] => only,
            [] => bail!("mirror {:?} has no destinations", mirror.name),
            _ => bail!(
                "mirror {:?} has several destinations ({:?}); name one with --destination",
                mirror.name,
                destination_names(mirror)
            ),
        },
    };
    if !dest.is_blob() {
        bail!(
            "destination {:?} of mirror {:?} is a Kafka topic; restore reads filesystem and S3 \
             backups",
            dest.effective_name(&mirror.name),
            mirror.name
        );
    }
    Ok(dest)
}

fn destination_names(mirror: &Mirror) -> Vec<String> {
    mirror
        .destinations
        .iter()
        .map(|d| d.effective_name(&mirror.name))
        .collect()
}

struct Backup<'a> {
    mirror: &'a Mirror,
    dest_name: &'a str,
    format: mirror_envelope::Format,
    chain_start: Option<u64>,
    mode: OffsetMode,
    source: &'a BackupSource,
}

/// What a verify says about the backup's floor.
struct FloorSummary {
    floor: mirror_fs::floor::Floor,
    below_floor: usize,
}

impl Backup<'_> {
    async fn dispatch<S: BlobStore + Send + Sync + 'static>(
        &self,
        store: S,
        location: &str,
        keyring: Option<Keyring>,
        target: Option<Target>,
        follow: Option<Duration>,
    ) -> Result<()> {
        match (follow, target) {
            (Some(poll_interval), Some(target)) => {
                self.follow(
                    Arc::new(store),
                    location,
                    keyring.map(Arc::new),
                    target,
                    poll_interval,
                )
                .await
            }
            (Some(_), None) => unreachable!("clap requires --topic with --follow"),
            (None, target) => self.run(&store, location, keyring.as_ref(), target).await,
        }
    }

    /// Follow the backup until SIGTERM or SIGINT. A failure that trying
    /// again can fix (an unreachable store or broker) opens the follower
    /// again after a backoff, as `run` does for a mirror; any other ends
    /// it.
    async fn follow<S: BlobStore + Send + Sync + 'static>(
        &self,
        store: Arc<S>,
        location: &str,
        keyring: Option<Arc<Keyring>>,
        target: Target,
        poll_interval: Duration,
    ) -> Result<()> {
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        super::install_shutdown_signals(&shutdown_tx)?;
        let mut backoff = super::RESTART_BACKOFF_MIN;
        loop {
            let started = std::time::Instant::now();
            // Startup (listing, counting, the resume check) stops at a
            // signal too: it only reads.
            let opened = tokio::select! {
                opened = self.open_follow(&store, location, &keyring, &target, poll_interval) => opened,
                _ = super::shutdown_signal(shutdown_rx.clone()) => {
                    println!("stopped");
                    return Ok(());
                }
            };
            let result = match opened {
                Ok((source, sink, at)) => {
                    println!(
                        "following: {location} into {}/{} from offset {at}",
                        target.topic, self.source.partition
                    );
                    mirror_core::run_mirror(
                        source,
                        sink,
                        super::shutdown_signal(shutdown_rx.clone()),
                    )
                    .await
                    .with_context(|| {
                        format!(
                            "following into {}/{} at {}",
                            target.topic,
                            self.source.partition,
                            target.connection.bootstrap_servers()
                        )
                    })
                }
                Err(e) => Err(e),
            };
            let err = match result {
                Ok(()) => {
                    println!("stopped");
                    return Ok(());
                }
                Err(e) => e,
            };
            if *shutdown_rx.borrow() || !super::is_transient(&err) {
                return Err(err);
            }
            if started.elapsed() > super::RESTART_BACKOFF_MAX {
                backoff = super::RESTART_BACKOFF_MIN;
            }
            tracing::error!(
                error = %format!("{err:#}"),
                retry_in_s = backoff.as_secs(),
                "following failed; it resumes at the target's high watermark, so it is opened again"
            );
            tokio::select! {
                _ = tokio::time::sleep(backoff) => {}
                _ = super::shutdown_signal(shutdown_rx.clone()) => {
                    println!("stopped");
                    return Ok(());
                }
            }
            backoff = (backoff * 2).min(super::RESTART_BACKOFF_MAX);
        }
    }

    /// Open the backup as a source and the target as a destination, and
    /// check that a target that is not empty may be resumed.
    async fn open_follow<S: BlobStore + Send + Sync + 'static>(
        &self,
        store: &Arc<S>,
        location: &str,
        keyring: &Option<Arc<Keyring>>,
        target: &Target,
        poll_interval: Duration,
    ) -> Result<(ChainSource<S>, KafkaSink, u64)> {
        let mut source = ChainSource::open(ChainSourceConfig {
            store: Arc::clone(store),
            location: location.to_string(),
            format: self.format,
            keyring: keyring.clone(),
            source: self.source.clone(),
            mode: self.mode,
            chain_start: self.chain_start,
            poll_interval,
        })
        .await
        .with_context(|| location.to_string())?;
        let mut sink_cfg = KafkaSinkConfig::new(
            target.connection.clone(),
            target.topic.clone(),
            self.source.partition,
        );
        sink_cfg.timestamp_mode = TimestampMode::Source;
        sink_cfg.keys = super::column_type_to_envelope(self.mirror.keys.unwrap_or_default().kind);
        sink_cfg.values =
            super::column_type_to_envelope(self.mirror.values.unwrap_or_default().kind);
        let mut sink = KafkaSink::open(sink_cfg).context("opening the target topic's producer")?;
        let at = sink
            .next_expected_offset()
            .await
            .context("reading the target's high watermark")?;
        if at > 0 {
            let (conn, group, topic, partition) = (
                target.connection.clone(),
                target.group_id.clone(),
                target.topic.clone(),
                self.source.partition,
            );
            let last = tokio::task::spawn_blocking(move || {
                mirror_kafka::read_record_at(
                    &conn,
                    &group,
                    &topic,
                    partition,
                    at - 1,
                    Duration::from_secs(10),
                )
            })
            .await?
            .context("reading the target's last record, to check that it is this backup's")?;
            source.check_resume(at, &last).await?;
            tracing::info!(
                offset = at - 1,
                "the target's last record is the backup's; resuming"
            );
        }
        Ok((source, sink, at))
    }

    async fn run<S: BlobStore>(
        &self,
        store: &S,
        location: &str,
        keyring: Option<&Keyring>,
        target: Option<Target>,
    ) -> Result<()> {
        let names = store
            .list()
            .await
            .with_context(|| format!("listing {location}"))?;
        let (chain, floor) = self
            .plan(&names, keyring)
            .with_context(|| location.to_string())?;
        tracing::info!(location, objects = chain.len(), "verifying every object");
        let reader = Reader {
            store,
            format: self.format,
            keyring,
            source: self.source,
        };
        let summary = reader.verify(&chain).await?;
        self.print_summary(location, &summary, floor.as_ref());
        self.mode.check(&summary)?;
        let Some(target) = target else {
            println!("verified: the backup can be restored with these offsets");
            return Ok(());
        };
        let keys = super::column_type_to_envelope(self.mirror.keys.unwrap_or_default().kind);
        let values = super::column_type_to_envelope(self.mirror.values.unwrap_or_default().kind);
        let mut producer = RestoreProducer::open(
            target.connection.clone(),
            target.topic.clone(),
            self.source.partition,
            keys,
            values,
        )
        .await
        .context("opening the target topic's producer")?;
        tracing::info!(
            topic = %target.topic,
            partition = self.source.partition,
            mode = ?self.mode,
            records = summary.records,
            "producing"
        );
        let report = mirror_restore::produce(&reader, &chain, &summary, self.mode, &mut producer)
            .await
            .with_context(|| {
                format!(
                    "restoring into {}/{} at {}",
                    target.topic,
                    self.source.partition,
                    target.connection.bootstrap_servers()
                )
            })?;
        println!(
            "restored: {} records to {}/{}, high watermark {}",
            report.records, target.topic, self.source.partition, report.high_watermark
        );
        Ok(())
    }

    /// The chain to read: from `--chain-start` exactly, or from the
    /// backup's floor.
    fn plan(
        &self,
        names: &[String],
        keyring: Option<&Keyring>,
    ) -> Result<(Vec<ChainObject>, Option<FloorSummary>)> {
        if let Some(start) = self.chain_start {
            return Ok((plan_chain(names, self.format, start, keyring)?, None));
        }
        let planned = plan_floor_chain(names, self.format, None)?;
        if planned.objects.is_empty() {
            bail!(match planned.floor {
                Some(f) => format!(
                    "the backup holds no objects at or above its floor, {}: every object expired",
                    f.offset
                ),
                None => "the directory holds no backup objects".to_string(),
            });
        }
        check_keys(&planned.objects, keyring)?;
        let floor = planned.floor.map(|floor| FloorSummary {
            floor,
            below_floor: planned.below_floor.len(),
        });
        Ok((planned.objects, floor))
    }

    fn print_summary(&self, location: &str, summary: &BackupSummary, floor: Option<&FloorSummary>) {
        println!(
            "backup: {location} (mirror {}, destination {})",
            self.mirror.name, self.dest_name
        );
        println!("source: {}/{}", self.source.topic, self.source.partition);
        if let Some(f) = floor {
            println!(
                "floor: {} (since {}; {} object(s) below it not read)",
                f.floor.offset,
                mirror_fs::floor::utc_rfc3339(f.floor.moved_at),
                f.below_floor
            );
        }
        println!("objects: {}", summary.objects.len());
        println!("offsets: {}-{}", summary.first_offset, summary.last_offset);
        println!("records: {}", summary.records);
        match summary.first_hole {
            None => println!("holes: 0"),
            Some(first) => println!("holes: {}, the first at offset {first}", summary.holes),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;
    use std::collections::HashMap;

    #[derive(Parser)]
    struct Cli {
        #[arg(long)]
        verify_only: bool,
        #[command(flatten)]
        security: TargetSecurityArgs,
    }

    struct Env(HashMap<&'static str, &'static str>);
    impl mirror_config::envsubst::Env for Env {
        fn lookup(&self, name: &str) -> Option<String> {
            self.0.get(name).map(|v| v.to_string())
        }
    }

    fn connection(args: &[&str]) -> KafkaConnection {
        let cli = Cli::try_parse_from(std::iter::once("restore").chain(args.iter().copied()))
            .expect("flags");
        let env = Env(HashMap::from([
            ("TARGET_USER", "ns.restore"),
            ("TARGET_PASSWORD", "hunter2"),
            ("TARGET_CA", "-----BEGIN CERTIFICATE-----"),
        ]));
        target_connection("kafka:9093".into(), &cli.security, &env).expect("connection")
    }

    fn expected(props: &[(&str, &str)]) -> KafkaConnection {
        KafkaConnection::new("kafka:9093")
            .with_properties(props.iter().map(|(k, v)| (k.to_string(), v.to_string())))
    }

    #[test]
    fn the_flags_reach_the_target_connection() {
        assert_eq!(
            connection(&[
                "--security-protocol",
                "SASL_SSL",
                "--sasl-mechanism",
                "SCRAM-SHA-256",
                "--sasl-username-env",
                "TARGET_USER",
                "--sasl-password-env",
                "TARGET_PASSWORD",
                "--ca-pem-env",
                "TARGET_CA",
            ]),
            expected(&[
                ("security.protocol", "SASL_SSL"),
                ("sasl.mechanism", "SCRAM-SHA-256"),
                ("sasl.username", "ns.restore"),
                ("sasl.password", "hunter2"),
                ("ssl.ca.pem", "-----BEGIN CERTIFICATE-----"),
            ])
        );
        // The default mechanism; no CA without TLS.
        assert_eq!(
            connection(&[
                "--security-protocol",
                "SASL_PLAINTEXT",
                "--sasl-username-env",
                "TARGET_USER",
                "--sasl-password-env",
                "TARGET_PASSWORD",
                "--ca-pem-env",
                "TARGET_CA",
            ]),
            expected(&[
                ("security.protocol", "SASL_PLAINTEXT"),
                ("sasl.mechanism", "SCRAM-SHA-512"),
                ("sasl.username", "ns.restore"),
                ("sasl.password", "hunter2"),
            ])
        );
        assert_eq!(connection(&[]), expected(&[]));
    }

    #[test]
    fn the_flags_are_refused_in_their_own_names() {
        let refused = |args: &[&str]| {
            let cli = Cli::try_parse_from(std::iter::once("restore").chain(args.iter().copied()))
                .expect("flags");
            format!("{:#}", cli.security.security().expect_err("refused"))
        };
        assert!(refused(&["--security-protocol", "SASL_SSL"])
            .contains("needs --sasl-username-env and --sasl-password-env"));
        assert!(refused(&[
            "--security-protocol",
            "SSL",
            "--sasl-username-env",
            "U",
            "--sasl-password-env",
            "P"
        ])
        .contains("drop the --sasl-* flags"));
        assert!(
            Cli::try_parse_from(["restore", "--verify-only", "--ca-pem-env", "CA"]).is_err(),
            "security flags without a target"
        );
    }
}
