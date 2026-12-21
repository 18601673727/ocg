use std::cmp::Ordering;
use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};

use ntex::client::Client;
use ntex::http::header;
use ntex::url::Url as Uri;

use crate::api::v1::{PORT_VARIABLE, TOKEN_VARIABLE};
use crate::network::http;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const REINSTALL: &str = "this OCG was not installed with install.sh; reinstall with: curl -fsSL https://github.com/18601673727/ocg/releases/latest/download/install.sh | sh";
const RELEASES: &str = "https://github.com/18601673727/ocg/releases";

#[derive(Clone)]
pub(crate) struct Install {
    pub(crate) prefix: PathBuf,
    pub(crate) data_directory: Option<PathBuf>,
    pub(crate) port: String,
    pub(crate) token: String,
}

fn setting<'a>(text: &'a str, key: &str) -> Option<&'a str> {
    let prefix = format!("{key}='");
    let mut values = text
        .lines()
        .filter_map(|line| line.strip_prefix(&prefix)?.strip_suffix('\''));
    let value = values.next()?;
    if values.next().is_some() {
        None
    } else {
        Some(value)
    }
}

pub(crate) fn install() -> Result<Install> {
    let exe = std::env::current_exe()
        .ok()
        .and_then(|exe| fs::canonicalize(exe).ok())
        .ok_or(REINSTALL)?;
    let settings = exe
        .parent()
        .and_then(Path::parent)
        .and_then(Path::parent)
        .ok_or(REINSTALL)?
        .join("ocg.env");
    let text = fs::read_to_string(&settings).map_err(|_| REINSTALL)?;
    let renames = [
        ("OCG_CONTROL_PORT", PORT_VARIABLE),
        ("OCG_CONTROL_TOKEN", TOKEN_VARIABLE),
    ]
    .into_iter()
    .filter(|(old, _)| {
        text.lines().any(|line| {
            line.strip_prefix(old)
                .is_some_and(|rest| rest.starts_with('='))
        })
    })
    .map(|(old, new)| format!("{old} to {new}"))
    .collect::<Vec<_>>();
    if !renames.is_empty() {
        return Err(format!(
            "{} uses obsolete settings: rename {}, then run ocg update again",
            settings.display(),
            renames.join(" and ")
        )
        .into());
    }
    let find = || -> Option<Install> {
        let ui = setting(&text, "OCG_UI_DIR")?;
        let prefix = PathBuf::from(ui.strip_suffix("/current/ui")?);
        if !prefix.is_absolute()
            || fs::canonicalize(prefix.join("current/ocg")).ok()? != fs::canonicalize(exe).ok()?
        {
            return None;
        }
        Some(Install {
            prefix,
            data_directory: setting(&text, crate::host::data_directory::DATA_DIRECTORY_VARIABLE)
                .map(PathBuf::from),
            port: setting(&text, PORT_VARIABLE)?.to_owned(),
            token: setting(&text, TOKEN_VARIABLE)?.to_owned(),
        })
    };
    find().ok_or_else(|| REINSTALL.into())
}

#[derive(Eq, PartialEq)]
pub(crate) struct Version {
    core: [u64; 3],
    pre: Vec<String>,
}
impl Version {
    pub(crate) fn parse(value: &str) -> Option<Self> {
        let (core, pre) = value
            .split_once('-')
            .map_or((value, None), |(a, b)| (a, Some(b)));
        let mut nums = core.split('.');
        let number = |s: &str| {
            if s.is_empty()
                || (s.len() > 1 && s.starts_with('0'))
                || !s.bytes().all(|c| c.is_ascii_digit())
            {
                None
            } else {
                s.parse().ok()
            }
        };
        let core = [
            number(nums.next()?)?,
            number(nums.next()?)?,
            number(nums.next()?)?,
        ];
        if nums.next().is_some() {
            return None;
        }
        let mut parts = Vec::new();
        if let Some(pre) = pre {
            for part in pre.split('.') {
                if part.is_empty()
                    || !part.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-')
                    || (part.len() > 1
                        && part.starts_with('0')
                        && part.bytes().all(|c| c.is_ascii_digit()))
                {
                    return None;
                }
                parts.push(part.to_owned());
            }
        }
        Some(Self { core, pre: parts })
    }
}
impl Ord for Version {
    fn cmp(&self, other: &Self) -> Ordering {
        self.core
            .cmp(&other.core)
            .then_with(|| match (self.pre.is_empty(), other.pre.is_empty()) {
                (true, true) => Ordering::Equal,
                (true, false) => Ordering::Greater,
                (false, true) => Ordering::Less,
                (false, false) => {
                    for (a, b) in self.pre.iter().zip(&other.pre) {
                        let an = a.bytes().all(|c| c.is_ascii_digit());
                        let bn = b.bytes().all(|c| c.is_ascii_digit());
                        let order = match (an, bn) {
                            (true, true) => a.len().cmp(&b.len()).then_with(|| a.cmp(b)),
                            (true, false) => Ordering::Less,
                            (false, true) => Ordering::Greater,
                            (false, false) => a.cmp(b),
                        };
                        if order != Ordering::Equal {
                            return order;
                        }
                    }
                    self.pre.len().cmp(&other.pre.len())
                }
            })
    }
}
impl PartialOrd for Version {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn allowed(url: &str, local: bool) -> Result<Uri> {
    let uri: Uri = url.parse()?;
    let scheme = uri.scheme_str().ok_or("release URL has no scheme")?;
    let host = uri.host().ok_or("release URL has no host")?;
    if scheme != "https"
        && !(local && scheme == "http" && matches!(host, "127.0.0.1" | "localhost"))
    {
        return Err("release URL must use HTTPS".into());
    }
    Ok(uri)
}

pub(crate) async fn fetch(client: &Client, url: &str, local: bool) -> Result<Vec<u8>> {
    let mut url = url.to_owned();
    for hop in 0..=5 {
        let uri = allowed(&url, local)?;
        let response = client
            .get(url.as_str())
            .force_close()
            .send()
            .await
            .map_err(|e| format!("release request failed: {e}"))?;
        let status = response.status();
        if status.is_redirection() {
            if hop == 5 {
                return Err("too many release redirects".into());
            }
            let location = response
                .headers()
                .get(header::LOCATION)
                .ok_or("redirect has no Location")?
                .to_str()?;
            url = if location.starts_with("https://") || location.starts_with("http://") {
                location.to_owned()
            } else if location.starts_with('/') {
                format!(
                    "{}://{}{}",
                    uri.scheme_str().ok_or("missing scheme")?,
                    uri.authority().ok_or("missing authority")?,
                    location
                )
            } else {
                format!(
                    "{}/{}",
                    url.rsplit_once('/').ok_or("invalid URL")?.0,
                    location
                )
            };
            continue;
        }
        if !status.is_success() {
            return Err(format!("release request returned {status}").into());
        }
        return response
            .body()
            .await
            .map(|bytes| bytes.to_vec())
            .map_err(|e| format!("release body failed: {e}").into());
    }
    Err("too many release redirects".into())
}

pub(crate) fn release_info(sums: &str) -> Result<(String, String)> {
    let mut version: Option<String> = None;
    let mut installer: Option<String> = None;
    for line in sums.lines() {
        let mut fields = line.split_whitespace();
        let Some(hash) = fields.next() else { continue };
        let Some(name) = fields.next().map(|s| s.trim_start_matches('*')) else {
            continue;
        };
        if name == "install.sh" && installer.replace(hash.to_owned()).is_some() {
            return Err("duplicate installer checksum".into());
        }
        if let Some(name) = name
            .strip_prefix("ocg-v")
            .and_then(|s| s.strip_suffix(".tar.gz"))
        {
            let parts: Vec<&str> = name.rsplitn(4, '-').collect();
            let target_parts = if parts.get(2) == Some(&"unknown") {
                4
            } else {
                3
            };
            let found = name
                .rsplitn(target_parts + 1, '-')
                .nth(target_parts)
                .filter(|found| Version::parse(found).is_some())
                .ok_or("invalid archive name in SHA256SUMS")?;
            if version.as_deref().is_some_and(|v| v != found) {
                return Err("release archives have different versions".into());
            }
            version = Some(found.to_owned());
        }
    }
    Ok((
        version.ok_or("no release archives in SHA256SUMS")?,
        installer.ok_or("missing installer checksum")?,
    ))
}

pub(crate) fn service_file(home: &Path) -> PathBuf {
    if cfg!(target_os = "macos") {
        home.join("Library/LaunchAgents/io.github.18601673727.ocg.plist")
    } else {
        home.join(".config/systemd/user/ocg.service")
    }
}

fn mirror() -> Option<String> {
    std::env::var("OCG_RELEASE_URL")
        .ok()
        .filter(|s| !s.is_empty())
}

pub(crate) fn release_page(version: &str) -> Option<String> {
    mirror()
        .is_none()
        .then(|| format!("{RELEASES}/tag/v{version}"))
}

pub(crate) async fn lookup(
    requested: Option<&str>,
) -> Result<(Client, String, bool, String, String)> {
    let mirror = mirror();
    let default_base = format!("{RELEASES}/download");
    let root = mirror
        .as_deref()
        .unwrap_or(&default_base)
        .trim_end_matches('/');
    let base = match requested {
        Some(version) => format!("{root}/v{version}"),
        None => format!(
            "{}/latest/download",
            root.strip_suffix("/download").unwrap_or(root)
        ),
    };
    let local = mirror.as_deref().is_some_and(|base| {
        base.parse::<Uri>().ok().is_some_and(|uri| {
            uri.scheme_str() == Some("http")
                && matches!(uri.host(), Some("127.0.0.1" | "localhost"))
        })
    });
    allowed(&base, local)?;
    let client = http::release_client().await?;
    let sums = fetch(&client, &format!("{base}/SHA256SUMS"), local).await?;
    let (version, checksum) = release_info(std::str::from_utf8(&sums)?)?;
    if requested.is_some_and(|v| v != version) {
        return Err("release version does not match request".into());
    }
    Ok((client, base, local, version, checksum))
}

#[derive(Clone, serde::Serialize, serde::Deserialize, ts_rs::TS)]
#[ts(rename = "UpdateState")]
pub(crate) struct State {
    pub to: String,
    pub phase: Phase,
    pub running_jobs: Option<u64>,
    pub message: Option<String>,
    pub started_at: u64,
}

#[derive(Clone, Copy, serde::Serialize, serde::Deserialize, ts_rs::TS)]
#[serde(rename_all = "snake_case")]
#[ts(rename = "UpdatePhase")]
pub(crate) enum Phase {
    Waiting,
    Installing,
    Succeeded,
    Failed,
}

pub(crate) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| {
            elapsed.as_millis().min(u128::from(u64::MAX)) as u64
        })
}

pub(crate) fn write_state(prefix: &Path, state: &State) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let temp = prefix.join(format!(".update-{}.tmp", uuid::Uuid::now_v7()));
    let result = (|| {
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&temp)?;
        serde_json::to_writer(&mut file, state)?;
        file.flush()?;
        fs::rename(&temp, prefix.join("update.json"))
    })();
    if result.is_err() {
        let _ = fs::remove_file(temp);
    }
    result
}

pub(crate) fn read_state(prefix: &Path) -> Option<State> {
    serde_json::from_slice(&fs::read(prefix.join("update.json")).ok()?).ok()
}

pub(crate) fn lock(prefix: &Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    let file = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(false)
        .mode(0o600)
        .open(prefix.join("update.lock"))?;
    file.try_lock().map_err(|error| match error {
        std::fs::TryLockError::WouldBlock => std::io::Error::from(std::io::ErrorKind::WouldBlock),
        std::fs::TryLockError::Error(error) => error,
    })?;
    Ok(file)
}
