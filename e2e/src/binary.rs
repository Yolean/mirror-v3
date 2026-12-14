//! Run the `mirror-v3` binary as a deployment does: a config file, the
//! environment, an exit code and the log on stderr. For what only a
//! process can show, such as whether `run` ends or keeps going.

use std::io::Read;
use std::path::PathBuf;
use std::process::{Command, ExitStatus, Stdio};
use std::sync::OnceLock;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};

/// The binary: `MIRROR_V3_BIN` when set (a test binary run elsewhere,
/// such as in a container, has no cargo target directory beside it), else
/// the one cargo builds next to the test binaries, built here once per
/// test process, in the profile of the test binary. `mirror-e2e` does not
/// depend on `mirror-bin`, so a binary left by an earlier build would be
/// stale after any change to the code; cargo does nothing when it is
/// current.
pub fn mirror_v3_binary() -> Result<PathBuf> {
    if let Some(path) = std::env::var_os("MIRROR_V3_BIN") {
        return Ok(PathBuf::from(path));
    }
    static BUILT: OnceLock<Result<PathBuf, String>> = OnceLock::new();
    BUILT
        .get_or_init(|| build_mirror_v3().map_err(|e| format!("{e:#}")))
        .clone()
        .map_err(|e| anyhow::anyhow!(e))
}

fn build_mirror_v3() -> Result<PathBuf> {
    let exe = std::env::current_exe().context("the test binary's path")?;
    let profile_dir = exe
        .parent()
        .and_then(|deps| deps.parent())
        .context("the target profile directory")?;
    let target_dir = profile_dir.parent().context("the target directory")?;
    let profile = profile_dir
        .file_name()
        .and_then(|n| n.to_str())
        .context("the profile's name")?;
    let cargo = std::env::var_os("CARGO").unwrap_or_else(|| "cargo".into());
    let mut build = Command::new(cargo);
    build.args(["build", "-p", "mirror-bin", "--locked", "--target-dir"]);
    build.arg(target_dir);
    // The directory of the dev profile is `debug`, of release `release`.
    match profile {
        "debug" => {}
        "release" => {
            build.arg("--release");
        }
        other => {
            build.args(["--profile", other]);
        }
    }
    let status = build.status().context("cargo build -p mirror-bin")?;
    if !status.success() {
        bail!("cargo build -p mirror-bin failed");
    }
    Ok(profile_dir.join("mirror-v3"))
}

/// What a run of the binary left.
pub struct Run {
    /// `None`: it was still running after the time given, and was killed.
    pub status: Option<ExitStatus>,
    /// Everything it logged. The tracing events are on stderr.
    pub stderr: String,
    pub elapsed: Duration,
}

impl Run {
    pub fn exited_with_error(&self) -> bool {
        self.status.is_some_and(|s| !s.success())
    }

    /// The error the process ended with, as it logged it: from "mirror
    /// exited with error" to the backtrace or the end.
    pub fn failure(&self) -> &str {
        let from = self
            .stderr
            .find("mirror exited with error")
            .unwrap_or(self.stderr.len());
        let rest = &self.stderr[from..];
        &rest[..rest.find("Stack backtrace").unwrap_or(rest.len())]
    }
}

/// `mirror-v3 run --config <yaml>` with `env` added to this process's, until
/// it exits or `wait` has passed, when it is killed. `MIRROR_V3_METRICS_PORT`
/// is set to a free port, as the default one is the host's to give once.
pub fn run_mirror_v3(yaml: &str, env: &[(String, String)], wait: Duration) -> Result<Run> {
    run_mirror_v3_until(yaml, env, wait, |_| false)
}

/// [`run_mirror_v3`], and killed as soon as `done` is true of what it has
/// logged, for a run that is expected to go on.
pub fn run_mirror_v3_until(
    yaml: &str,
    env: &[(String, String)],
    wait: Duration,
    done: impl Fn(&str) -> bool,
) -> Result<Run> {
    run_with_config(&["run"], &[], yaml, env, wait, done)
}

/// `mirror-v3 <subcommand>` with `--config <yaml>` and `args` after it, as
/// [`run_mirror_v3_until`].
pub fn run_with_config(
    subcommand: &[&str],
    args: &[String],
    yaml: &str,
    env: &[(String, String)],
    wait: Duration,
    done: impl Fn(&str) -> bool,
) -> Result<Run> {
    let dir = tempfile::tempdir().context("a directory for the config")?;
    let config = dir.path().join("mirror-v3.yaml");
    std::fs::write(&config, yaml).context("writing the config")?;
    let metrics_port = portpicker::pick_unused_port().context("no free port")?;
    let mut child = Command::new(mirror_v3_binary()?)
        .args(subcommand)
        .arg("--config")
        .arg(&config)
        .args(args)
        .envs(env.iter().map(|(k, v)| (k, v)))
        .env("MIRROR_V3_METRICS_PORT", metrics_port.to_string())
        .env("RUST_LOG", "info")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .context("starting mirror-v3")?;
    let mut pipe = child.stderr.take().context("stderr")?;
    let log = std::sync::Arc::new(std::sync::Mutex::new(Vec::<u8>::new()));
    let reader = {
        let log = std::sync::Arc::clone(&log);
        std::thread::spawn(move || {
            let mut buf = [0u8; 4096];
            while let Ok(n) = pipe.read(&mut buf) {
                if n == 0 {
                    break;
                }
                log.lock().unwrap().extend_from_slice(&buf[..n]);
            }
        })
    };
    let started = Instant::now();
    let text = |log: &std::sync::Mutex<Vec<u8>>| {
        String::from_utf8_lossy(&log.lock().unwrap()).into_owned()
    };
    let status = loop {
        if let Some(status) = child.try_wait().context("waiting for mirror-v3")? {
            break Some(status);
        }
        if started.elapsed() >= wait || done(&text(&log)) {
            let _ = child.kill();
            let _ = child.wait();
            break None;
        }
        std::thread::sleep(Duration::from_millis(100));
    };
    let elapsed = started.elapsed();
    let _ = reader.join();
    Ok(Run {
        status,
        stderr: text(&log),
        elapsed,
    })
}
