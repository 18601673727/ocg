use std::cmp::Ordering;
use std::error::Error;
use std::fs::{self, DirBuilder};
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitStatus, Stdio};
use std::time::Duration;
use std::time::Instant;

use ntex::client::error::{ClientError, ConnectError};
use ntex::client::{Client, ClientConfig};
use ntex::http::header;
use ntex::time::Millis;

use crate::host::update::{self, Install, Phase, State, Version, fetch, install};
use crate::network::http;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
async fn write_progress(prefix: &Path, state: &State) -> Result<()> {
    let prefix = prefix.to_path_buf();
    let state = state.clone();
    ntex::rt::spawn_blocking(move || update::write_state(&prefix, &state))
        .await
        .map_err(|_| "progress writer stopped")??;
    Ok(())
}

async fn wait_jobs(install: &Install, state: &mut State) -> Result<()> {
    let config = ClientConfig::new()
        .set_response_timeout(Millis(2_000))
        .set_response_payload_timeout(Millis(2_000));
    let client = Client::builder().build(ntex::SharedCfg::new("update-health").add(config));
    let auth = http::authorization(&install.token)?;
    let url = format!("http://127.0.0.1:{}/api/v1/health", install.port);
    let prepare_url = format!("http://127.0.0.1:{}/api/v1/update", install.port);
    let deadline = Instant::now() + Duration::from_secs(300);
    loop {
        if Instant::now() >= deadline {
            return Err("Jobs did not drain within five minutes; use --yes to override".into());
        }
        let response = match client
            .get(url.as_str())
            .header(header::AUTHORIZATION, auth.clone())
            .send()
            .await
        {
            Ok(response) => response,
            Err(error) if matches!(&*error, ClientError::Connect(ConnectError::Disconnected(Some(error))) if error.kind() == std::io::ErrorKind::ConnectionRefused) =>
            {
                println!("OCG is not running; updating now");
                return Ok(());
            }
            Err(error) => return Err(format!("health request failed: {error}").into()),
        };
        if !response.status().is_success() {
            return Err(format!("health request returned {}", response.status()).into());
        }
        let body = response
            .body()
            .await
            .map_err(|error| format!("health body failed: {error}"))?;
        let value: serde_json::Value = serde_json::from_slice(&body)?;
        let counter = |name: &str| -> Result<u64> {
            value
                .pointer(&format!("/queue/{name}"))
                .and_then(serde_json::Value::as_u64)
                .ok_or_else(|| format!("health response has no queue {name} counter").into())
        };
        let running = counter("running")?;
        let ready = counter("ready")?;
        let pending = counter("pending")?;
        counter("delayed")?;
        let commands = counter("commands_waiting")?;
        if running == 0 && ready == 0 && commands == 0 {
            let response = client
                .post(prepare_url.as_str())
                .header(header::AUTHORIZATION, auth.clone())
                .send_json(&serde_json::json!({ "version": state.to, "prepare": true }))
                .await
                .map_err(|error| format!("update admission request failed: {error}"))?;
            if !response.status().is_success() {
                return Err(format!(
                    "could not pause Job admission: {} (use --yes to override)",
                    response.status()
                )
                .into());
            }
            let body = response
                .body()
                .await
                .map_err(|error| format!("update admission body failed: {error}"))?;
            let value: serde_json::Value = serde_json::from_slice(&body)?;
            match value.get("idle").and_then(serde_json::Value::as_bool) {
                Some(true) => break,
                Some(false) => {}
                None => return Err("update admission response has no idle result".into()),
            }
        }
        state.running_jobs = Some(running);
        write_progress(&install.prefix, state).await?;
        println!(
            "waiting for Jobs: {running} running, {ready} ready, {pending} pending (use --yes to update now)"
        );
        ntex::time::sleep(Duration::from_secs(5)).await;
    }
    Ok(())
}

struct StageDir(PathBuf);

impl Drop for StageDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Download {
    version: String,
    installer: Vec<u8>,
    stage: Option<StageDir>,
}

fn remove_stale_stages(prefix: &Path) {
    let Ok(entries) = fs::read_dir(prefix) else {
        return;
    };
    for entry in entries.flatten() {
        if !entry
            .file_name()
            .to_string_lossy()
            .starts_with("update-stage-")
        {
            continue;
        }
        let path = entry.path();
        let is_dir = fs::symlink_metadata(&path).is_ok_and(|meta| meta.is_dir());
        let _ = if is_dir {
            fs::remove_dir_all(&path)
        } else {
            fs::remove_file(&path)
        };
    }
}

async fn stage_release(install: &Install, version: &str, installer: &[u8]) -> Result<StageDir> {
    let dir = install
        .prefix
        .join(format!("update-stage-{}", uuid::Uuid::now_v7()));
    let guard = StageDir(dir.clone());
    let prefix = install.prefix.clone();
    let version = version.to_owned();
    let installer = installer.to_vec();
    ntex::rt::spawn_blocking(move || -> std::result::Result<(), String> {
        DirBuilder::new()
            .mode(0o700)
            .create(&dir)
            .map_err(|error| error.to_string())?;
        let scripts = std::env::temp_dir().join(format!("ocg-update-{}", uuid::Uuid::now_v7()));
        DirBuilder::new()
            .mode(0o700)
            .create(&scripts)
            .map_err(|error| error.to_string())?;
        let result = (|| -> Result<(ExitStatus, Option<String>)> {
            let file = scripts.join("install.sh");
            fs::write(&file, &installer)?;
            let mut command = Command::new("/bin/sh");
            command
                .arg(file)
                .arg("--stage")
                .arg(&dir)
                .arg("--version")
                .arg(&version)
                .arg("--prefix")
                .arg(&prefix);
            run_installer_command(command)
        })();
        let _ = fs::remove_dir_all(&scripts);
        let (status, message) = result.map_err(|error| error.to_string())?;
        if status.success() {
            Ok(())
        } else {
            Err(message.unwrap_or_else(|| "release staging failed".to_owned()))
        }
    })
    .await
    .map_err(|_| "release staging stopped")??;
    Ok(guard)
}
async fn prepare(
    install: &Install,
    requested: Option<&str>,
    check: bool,
    yes: bool,
    state: &mut Option<State>,
) -> Result<Option<Download>> {
    let (client, base, local, version, checksum) = update::lookup(requested).await?;
    let current = env!("CARGO_PKG_VERSION");
    let order = Version::parse(&version)
        .ok_or("invalid release version")?
        .cmp(&Version::parse(current).ok_or("invalid running version")?);
    if check {
        println!("running {current}, latest {version}");
        return Ok(None);
    }
    if order == Ordering::Equal || (requested.is_none() && order != Ordering::Greater) {
        println!("up to date");
        return Ok(None);
    }
    if order == Ordering::Less {
        println!("downgrading from {current} to {version}");
    }
    if state.is_none() {
        *state = Some(State {
            to: version.clone(),
            phase: Phase::Waiting,
            running_jobs: None,
            message: None,
            started_at: update::now_ms(),
        });
    }
    if let Some(progress) = state.as_mut() {
        write_progress(&install.prefix, progress).await?;
    }
    let installer = fetch(&client, &format!("{base}/install.sh"), local).await?;
    let actual = aws_lc_rs::digest::digest(&aws_lc_rs::digest::SHA256, &installer)
        .as_ref()
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();
    if actual != checksum {
        return Err("installer checksum mismatch".into());
    }
    let stage = if String::from_utf8_lossy(&installer).contains("--stage") {
        Some(stage_release(install, &version, &installer).await?)
    } else {
        None
    };
    if !yes && let Some(progress) = state.as_mut() {
        ntex::time::timeout(Duration::from_secs(300), wait_jobs(install, progress))
            .await
            .map_err(|_| "Jobs did not drain within five minutes; use --yes to override")??;
    }
    Ok(Some(Download {
        version,
        installer,
        stage,
    }))
}

pub(super) fn run(args: Vec<String>) -> Result<()> {
    let mut check = false;
    let mut yes = false;
    let mut version = None;
    let mut args = args.into_iter();
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--check" if !check => check = true,
            "--yes" if !yes => yes = true,
            "--version" if version.is_none() => {
                let value = args.next().ok_or("--version requires a version")?;
                Version::parse(&value).ok_or("invalid version")?;
                version = Some(value);
            }
            _ => return Err("usage: ocg update [--check] [--version X.Y.Z] [--yes]".into()),
        }
    }
    let install = install()?;
    if let Some(directory) = &install.data_directory {
        http::initialize(directory)?;
    }
    let start = Instant::now();
    let _lock = loop {
        match update::lock(&install.prefix) {
            Ok(lock) => break lock,
            Err(error)
                if error.kind() == std::io::ErrorKind::WouldBlock
                    && start.elapsed() < Duration::from_secs(2) =>
            {
                std::thread::sleep(Duration::from_millis(100))
            }
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                return Err("an update is already running".into());
            }
            Err(error) => return Err(error.into()),
        }
    };
    if !check {
        remove_stale_stages(&install.prefix);
    }
    let mut state = if !check
        && version
            .as_deref()
            .is_some_and(|v| v != env!("CARGO_PKG_VERSION"))
    {
        let to = version.as_deref().unwrap_or_default();
        Some(
            update::read_state(&install.prefix)
                .filter(|state| {
                    state.to == to
                        && matches!(state.phase, Phase::Waiting)
                        && update::now_ms().saturating_sub(state.started_at) < 15_000
                })
                .unwrap_or_else(|| State {
                    to: to.to_owned(),
                    phase: Phase::Waiting,
                    running_jobs: None,
                    message: None,
                    started_at: update::now_ms(),
                }),
        )
    } else {
        None
    };
    if let Some(progress) = &state {
        update::write_state(&install.prefix, progress)?;
    }
    let error_target = version.clone();
    let (prepared, returned_state) = ntex::rt::System::build()
        .name("ocg-update")
        .signals(false)
        .build(ntex::rt::DefaultRuntime)
        .block_on({
            let install = install.clone();
            async move {
                let mut state = state;
                let result = prepare(&install, version.as_deref(), check, yes, &mut state).await;
                (result, state)
            }
        });
    state = returned_state;
    if !check
        && prepared.is_err()
        && state.is_none()
        && let Some(to) = error_target
    {
        state = Some(State {
            to,
            phase: Phase::Waiting,
            running_jobs: None,
            message: None,
            started_at: update::now_ms(),
        });
    }
    let result = (|| -> Result<Option<i32>> {
        let Some(download) = prepared? else {
            return Ok(None);
        };
        if let Some(progress) = state.as_mut() {
            progress.phase = Phase::Installing;
            progress.running_jobs = None;
            update::write_state(&install.prefix, progress)?;
        }
        let dir = std::env::temp_dir().join(format!("ocg-update-{}", uuid::Uuid::now_v7()));
        DirBuilder::new().mode(0o700).create(&dir)?;
        let result = run_installer(&dir, &install.prefix, &download);
        if let Err(error) = fs::remove_dir_all(&dir) {
            eprintln!("warning: failed to remove temporary update directory: {error}");
        }
        let (status, message) = result?;
        if !status.success() {
            if let Some(progress) = state.as_mut() {
                progress.message = message;
            }
            return Ok(Some(status.code().unwrap_or(1)));
        }
        Ok(Some(0))
    })();
    if let Some(progress) = state.as_mut() {
        match &result {
            Ok(Some(0)) => {
                progress.phase = Phase::Succeeded;
                progress.running_jobs = None;
            }
            Ok(Some(_)) => {
                progress.phase = Phase::Failed;
                if progress.message.is_none() {
                    progress.message = Some("installer failed".to_owned());
                }
            }
            Ok(None) => {
                if matches!(progress.phase, Phase::Waiting) {
                    progress.phase = Phase::Succeeded;
                    progress.running_jobs = None;
                }
            }
            Err(error) => {
                progress.phase = Phase::Failed;
                progress.message = Some(error.to_string());
            }
        }
        if let Err(error) = update::write_state(&install.prefix, progress) {
            if matches!(&result, Ok(Some(0)) | Ok(None)) {
                return Err(error.into());
            }
            eprintln!("warning: failed to write update state: {error}");
        }
    }
    match result? {
        Some(code) if code != 0 => std::process::exit(code),
        Some(_) | None => Ok(()),
    }
}

fn run_installer(
    dir: &Path,
    prefix: &Path,
    download: &Download,
) -> Result<(std::process::ExitStatus, Option<String>)> {
    let file = dir.join("install.sh");
    fs::write(&file, &download.installer)?;
    let home = std::env::var_os("HOME").ok_or("HOME is not set")?;
    let home = Path::new(&home);
    let service = update::service_file(home);
    let mut command = Command::new("/bin/sh");
    command
        .arg(file)
        .arg("--version")
        .arg(&download.version)
        .arg("--prefix")
        .arg(prefix);
    if let Some(stage) = &download.stage {
        command.arg("--from").arg(&stage.0);
    }
    if !service.is_file() {
        command.arg("--no-service");
    }
    run_installer_command(command)
}

fn run_installer_command(mut command: Command) -> Result<(ExitStatus, Option<String>)> {
    // The installer uses curl to download the release archive.
    http::configure_installer_proxy(&mut command);
    command.stderr(Stdio::piped());
    let mut child = command.spawn()?;
    let stderr = child.stderr.take().ok_or("installer stderr unavailable")?;
    let mut message = None;
    let mut fallback = None;
    let mut reader = BufReader::new(stderr);
    let mut line_buf = Vec::new();
    let mut read_error = None;
    loop {
        line_buf.clear();
        match reader.read_until(b'\n', &mut line_buf) {
            Ok(0) => break,
            Ok(_) => {
                while matches!(line_buf.last(), Some(b'\n' | b'\r')) {
                    line_buf.pop();
                }
                let line = String::from_utf8_lossy(&line_buf).into_owned();
                let _ = writeln!(std::io::stderr().lock(), "{line}");
                if line.starts_with("Update to ") || line.starts_with("OCG did not") {
                    message = Some(line);
                } else if line.starts_with("OCG failed:")
                    || (fallback.is_none() && !line.trim().is_empty())
                {
                    fallback = Some(line);
                }
            }
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(error) => {
                read_error = Some(error);
                break;
            }
        }
    }
    let status = child.wait()?;
    if let Some(error) = read_error
        && status.success()
    {
        return Err(error.into());
    }
    Ok((status, message.or(fallback)))
}
