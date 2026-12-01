use std::{fs, path::Path};

use anyhow::{Context, Result};
use iroh::SecretKey;

pub fn load_or_create(path: &Path) -> Result<SecretKey> {
    if path.exists() {
        let raw = fs::read(path).context("read identity")?;
        let bytes: [u8; 32] = raw
            .as_slice()
            .try_into()
            .context("identity must contain 32 bytes")?;
        return Ok(SecretKey::from_bytes(&bytes));
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).context("create identity directory")?;
    }
    let key = SecretKey::generate();
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path).context("create identity")?;
    use std::io::Write;
    file.write_all(&key.to_bytes()).context("write identity")?;
    file.sync_all().context("sync identity")?;
    Ok(key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn identity_is_stable() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("nested").join("node.key");
        let first = load_or_create(&path).unwrap().public();
        let second = load_or_create(&path).unwrap().public();
        assert_eq!(first, second);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }
}
