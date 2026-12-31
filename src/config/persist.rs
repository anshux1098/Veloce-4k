use crate::config::FileConfig;
use std::fs::{self, File};
use std::io::Write;
use std::path::Path;
use std::thread;
use std::time::Duration;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum PersistError {
    #[error("failed to serialize config.toml: {0}")]
    Serialize(#[from] toml::ser::Error),
    #[error("failed to write config.toml: {0}")]
    Io(#[from] std::io::Error),
}

/// Write `config.toml` atomically (`tmp` + `sync_all` + rename/replace).
/// Retries transiently on Windows to survive Defender / Explorer sharing-violation locks.
pub fn write_config_atomic(path: &Path, cfg: &FileConfig) -> Result<(), PersistError> {
    let serialized = toml::to_string_pretty(cfg)?;
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::create_dir_all(parent)?;

    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("config.toml");
    let tmp_path = parent.join(format!(".{file_name}.{}.tmp", std::process::id()));

    {
        let mut f = File::create(&tmp_path)?;
        f.write_all(serialized.as_bytes())?;
        f.flush()?;
        f.sync_all()?;
    }

    let backoffs_ms = [25u64, 50, 75, 100, 150];
    let mut last_err = None;
    for (attempt, delay) in backoffs_ms.iter().enumerate() {
        match replace_file(&tmp_path, path) {
            Ok(()) => return Ok(()),
            Err(e) => {
                last_err = Some(e);
                if attempt + 1 < backoffs_ms.len() {
                    thread::sleep(Duration::from_millis(*delay));
                }
            }
        }
    }

    let _ = fs::remove_file(&tmp_path);
    Err(PersistError::Io(
        last_err.unwrap_or_else(|| std::io::Error::other("atomic rename failed")),
    ))
}

fn replace_file(src: &Path, dst: &Path) -> std::io::Result<()> {
    match fs::rename(src, dst) {
        Ok(()) => Ok(()),
        Err(e) => {
            // On Windows, fs::rename may fail if dst already exists or is briefly locked.
            #[cfg(windows)]
            {
                let _ = fs::remove_file(dst);
                fs::rename(src, dst).map_err(|_| e)
            }
            #[cfg(not(windows))]
            {
                Err(e)
            }
        }
    }
}

/// Generate a 64-char cryptographically random hex secret.
pub fn generate_secret_hex() -> String {
    let mut bytes = [0u8; 32];
    rand::RngCore::fill_bytes(&mut rand::rngs::OsRng, &mut bytes);
    hex::encode(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn atomic_write_roundtrip() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("config.toml");
        let mut cfg = FileConfig::default();
        cfg.proxy.ring_buffer_mb = 192;
        write_config_atomic(&path, &cfg).unwrap();

        // Second overwrite verifies replace works cleanly on Windows.
        cfg.proxy.ring_buffer_mb = 256;
        write_config_atomic(&path, &cfg).unwrap();

        let text = fs::read_to_string(&path).unwrap();
        let parsed: FileConfig = toml::from_str(&text).unwrap();
        assert_eq!(parsed.proxy.ring_buffer_mb, 256);
    }
}
