use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use super::{ProxySettings, SystemPolicy, SystemPolicyError};
use crate::db::entities::CredentialSecret;
use crate::db::{CredentialKey, database_file, load_credential_key};
use crate::host::data_directory::DataDirectory;

const PROXY_FILE: &str = "ocg-proxy.json";

#[derive(serde::Deserialize, serde::Serialize)]
struct ProxyFile {
    #[serde(flatten)]
    settings: ProxySettings,
    #[serde(skip_serializing_if = "Option::is_none")]
    encrypted_password: Option<EncryptedPassword>,
}

#[derive(serde::Deserialize, serde::Serialize)]
struct EncryptedPassword {
    nonce: [u8; 12],
    ciphertext: Vec<u8>,
}

impl ProxySettings {
    fn password_aad(&self) -> Option<String> {
        match self {
            Self::Custom {
                url,
                username: Some(username),
            } => Some(format!("ocg.proxy.password\0{url}\0{username}")),
            Self::Custom { username: None, .. } | Self::System | Self::None => None,
        }
    }

    pub(crate) fn load(directory: &Path) -> io::Result<(Self, Option<CredentialSecret>)> {
        let file: ProxyFile = match fs::read(directory.join(PROXY_FILE)) {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                return Ok((Self::System, None));
            }
            Err(error) => return Err(error),
        };
        let invalid = || io::Error::other("could not decrypt the saved proxy password");
        let password = match (file.settings.password_aad(), file.encrypted_password) {
            (None, None) => None,
            (Some(aad), Some(sealed)) => {
                let key = load_credential_key(directory)
                    .map_err(io::Error::other)?
                    .ok_or_else(invalid)?;
                Some(
                    key.open_secret(aad.as_bytes(), sealed.nonce, &sealed.ciphertext)
                        .map_err(io::Error::other)?
                        .ok_or_else(invalid)?,
                )
            }
            _ => return Err(invalid()),
        };
        Ok((file.settings, password))
    }

    pub(crate) fn save(
        &self,
        directory: &Path,
        password: Option<&CredentialSecret>,
        key: Option<&CredentialKey>,
    ) -> io::Result<()> {
        let encrypted_password = match (self.password_aad(), password, key) {
            (None, None, None) => None,
            (Some(aad), Some(password), Some(key)) => {
                let (nonce, ciphertext) = key
                    .seal_secret(aad.as_bytes(), password)
                    .map_err(io::Error::other)?;
                Some(EncryptedPassword { nonce, ciphertext })
            }
            _ => {
                return Err(io::Error::other(
                    "missing proxy credentials or encryption key",
                ));
            }
        };
        let config = ProxyFile {
            settings: self.clone(),
            encrypted_password,
        };
        let temporary = directory.join(format!(".ocg-proxy-{}.tmp", uuid::Uuid::now_v7()));
        let mut file = crate::host::data_directory::private_file(&mut OpenOptions::new())
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        let result = (|| {
            serde_json::to_writer(&mut file, &config)?;
            file.sync_all()?;
            drop(file);
            fs::rename(&temporary, directory.join(PROXY_FILE))
        })();
        if result.is_err() {
            let _ = fs::remove_file(temporary);
        }
        result
    }
}

impl SystemPolicy {
    pub(super) fn publish(
        &self,
        data_directory: &DataDirectory,
        path: &Path,
    ) -> Result<(), SystemPolicyError> {
        let directory = data_directory.root();
        let directory_file = open_directory(directory).map_err(|source| {
            io_error(
                path,
                "open policy directory for durable publication",
                source,
            )
        })?;
        ensure_no_database(data_directory, path)?;
        let bytes = self.to_conf().into_bytes();
        static NEXT_TEMPORARY: AtomicU64 = AtomicU64::new(0);
        let temporary = directory.join(format!(
            ".ocg-conf-{}-{}.tmp",
            std::process::id(),
            NEXT_TEMPORARY.fetch_add(1, Ordering::Relaxed),
        ));
        let mut file = crate::host::data_directory::private_file(&mut OpenOptions::new())
            .write(true)
            .create_new(true)
            .open(&temporary)
            .map_err(|source| {
                io_error(
                    path,
                    format!("create temporary file {}", temporary.display()),
                    source,
                )
            })?;
        file.write_all(&bytes)
            .and_then(|()| file.flush())
            .and_then(|()| file.sync_all())
            .map_err(|source| {
                io_error(
                    path,
                    format!("write and persist temporary file {}", temporary.display()),
                    source,
                )
            })?;
        drop(file);
        fs::hard_link(&temporary, path).map_err(|source| {
            io_error(
                path,
                format!("publish without overwrite from {}", temporary.display()),
                source,
            )
        })?;
        fs::remove_file(&temporary).map_err(|source| {
            io_error(
                path,
                format!("remove published temporary file {}", temporary.display()),
                source,
            )
        })?;
        if let Some(directory_file) = directory_file {
            directory_file.sync_all().map_err(|source| {
                io_error(
                    path,
                    "persist policy directory entry (publication durability uncertain)",
                    source,
                )
            })?;
        }
        Ok(())
    }
}

pub(super) fn ensure_no_database(
    data_directory: &DataDirectory,
    path: &Path,
) -> Result<(), SystemPolicyError> {
    let database = database_file(data_directory.database_path());
    match fs::symlink_metadata(&database) {
        Ok(_) => Err(SystemPolicyError::Missing {
            path: path.to_path_buf(),
            database,
        }),
        Err(source) if source.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(source) => Err(io_error(
            path,
            format!("inspect database {}", database.display()),
            source,
        )),
    }
}

pub(super) fn io_error(
    path: &Path,
    operation: impl Into<String>,
    source: io::Error,
) -> SystemPolicyError {
    SystemPolicyError::Io {
        path: path.to_path_buf(),
        operation: operation.into(),
        source,
    }
}

#[cfg(unix)]
fn open_directory(path: &Path) -> io::Result<Option<File>> {
    File::open(path).map(Some)
}

#[cfg(not(unix))]
fn open_directory(_path: &Path) -> io::Result<Option<File>> {
    Ok(None)
}
