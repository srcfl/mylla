//! Who this device is, and who the person behind it is: the device key, passkeys, the page where
//! they are used, certificates that they sign, and whether the person is here now.

pub mod cert;
pub mod oauth;
pub mod page;
pub mod passkey;
pub mod presence;

use std::{
    fs::{self, DirBuilder, File, Permissions},
    io::{self, Read, Write},
    os::unix::fs::{DirBuilderExt, PermissionsExt},
    path::{Path, PathBuf},
};

use data_encoding::HEXLOWER;
use mylla_core::op::DeviceKey;
use rand::{TryRng, rngs::SysRng};

const FILE: &str = "device.key";
/// The agent and person that the key is bound as in channels.
const NAMES: &str = "device.names";
/// Names the format, so that a later one can be told apart.
const START: &str = "mylla-device-key-v1 ";

#[derive(Debug, thiserror::Error)]
pub enum KeyError {
    #[error("other users can open {0}; if nobody has, run `chmod 600` on it")]
    Exposed(PathBuf),
    /// We never replace a key on our own: it is what other members know this device by.
    #[error("{0} is not a device key")]
    Damaged(PathBuf),
    #[error("cannot use {0}: {1}")]
    Io(PathBuf, #[source] io::Error),
    #[error(
        "the device key in this home is bound as {bound}, so it cannot be {now} too; start {now} \
         with a home of its own (--home or MYLLA_HOME)"
    )]
    OtherAgent { bound: String, now: String },
}

/// Makes the state directory if there is none. Only this user may open it: next to the key, it has
/// the indexes of the folders, with the names of files and who changed them and why.
fn private_dir(dir: &Path) -> io::Result<()> {
    DirBuilder::new().recursive(true).mode(0o700).create(dir)?;
    if fs::metadata(dir)?.permissions().mode() & 0o077 != 0 {
        fs::set_permissions(dir, Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Reads the key of this device from the state directory. The first time, makes one.
///
/// It is in a file that only this user can open. The system keychain is for later. If other users
/// can open the directory, they lose that access.
pub fn device_key(state_dir: &Path) -> Result<DeviceKey, KeyError> {
    private_dir(state_dir).map_err(|error| KeyError::Io(state_dir.to_owned(), error))?;
    let path = state_dir.join(FILE);
    let io = |error| KeyError::Io(path.clone(), error);
    if let Some(key) = read(&path)? {
        return Ok(key);
    }

    let mut secret = [0; 32];
    SysRng
        .try_fill_bytes(&mut secret)
        .map_err(|error| io(io::Error::other(error)))?;
    let create = || {
        // Under another name until it is complete. Only this user can open it.
        let mut file = tempfile::NamedTempFile::new_in(state_dir)?;
        writeln!(file, "{START}{}", HEXLOWER.encode(&secret))?;
        file.as_file().sync_all()?;
        file.persist_noclobber(&path)?;
        File::open(state_dir)?.sync_all()
    };
    match create() {
        Ok(()) => Ok(DeviceKey::from_bytes(&secret)),
        // Another process was faster. Its key is the one that counts.
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
            read(&path)?.ok_or_else(|| io(error))
        }
        Err(error) => Err(io(error)),
    }
}

/// Checks that the device key is used as the agent and person that it was first used as, and notes
/// them the first time.
///
/// A device binds itself in a folder's channel under the names that Myllra gives. Bound again under
/// other names, the greater ones would count on every device, and the writes of the other agent
/// would no longer be verified. So a home and its key belong to one agent (one key per daemon and
/// agent, spec §4.6).
pub fn check_names(state_dir: &Path, agent: &str, person: &str) -> Result<(), KeyError> {
    let path = state_dir.join(NAMES);
    let io = |error| KeyError::Io(path.clone(), error);
    let now = format!("{agent} ({person})");
    match fs::read_to_string(&path) {
        Ok(bound) => match bound.trim_end() == now {
            true => Ok(()),
            false => Err(KeyError::OtherAgent {
                bound: bound.trim_end().to_owned(),
                now,
            }),
        },
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let mut file = tempfile::NamedTempFile::new_in(state_dir).map_err(io)?;
            writeln!(file, "{now}").map_err(io)?;
            file.as_file().sync_all().map_err(io)?;
            match file.persist_noclobber(&path) {
                Ok(_) => Ok(()),
                // Another process was faster. Its names count.
                Err(error) if error.error.kind() == io::ErrorKind::AlreadyExists => {
                    check_names(state_dir, agent, person)
                }
                Err(error) => Err(io(error.error)),
            }
        }
        Err(error) => Err(io(error)),
    }
}

/// Returns `None` if there is no file.
fn read(path: &Path) -> Result<Option<DeviceKey>, KeyError> {
    let io = |error| KeyError::Io(path.to_owned(), error);
    let file = match File::open(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        file => file.map_err(io)?,
    };
    if file.metadata().map_err(io)?.permissions().mode() & 0o077 != 0 {
        return Err(KeyError::Exposed(path.to_owned()));
    }
    let mut text = Vec::new();
    file.take(1024).read_to_end(&mut text).map_err(io)?;
    let secret = text
        .trim_ascii_end()
        .strip_prefix(START.as_bytes())
        .and_then(|hex| HEXLOWER.decode(hex).ok())
        .and_then(|secret| secret.try_into().ok())
        .ok_or_else(|| KeyError::Damaged(path.to_owned()))?;
    Ok(Some(DeviceKey::from_bytes(&secret)))
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;

    fn mode(path: &Path) -> u32 {
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn the_key_is_made_once_and_is_private() {
        let dir = tempfile::tempdir().unwrap();
        let state = dir.path().join("share/mylla");
        let key = device_key(&state).unwrap();
        assert_eq!(mode(&state), 0o700);
        assert_eq!(mode(&state.join(FILE)), 0o600);
        assert_eq!(device_key(&state).unwrap().id(), key.id());
        // No temporary file is left.
        assert_eq!(fs::read_dir(&state).unwrap().count(), 1);

        let other = device_key(dir.path()).unwrap();
        assert_ne!(other.id(), key.id());
    }

    /// The directory also has the indexes, with the names of files and what people wrote about them.
    #[test]
    fn other_users_lose_access_to_the_directory() {
        let dir = tempfile::tempdir().unwrap();
        // The first time, there is no key yet. The second time, there is.
        for open in [0o755, 0o770] {
            fs::set_permissions(dir.path(), fs::Permissions::from_mode(open)).unwrap();
            device_key(dir.path()).unwrap();
            assert_eq!(mode(dir.path()), 0o700);
        }
    }

    #[test]
    fn a_key_that_others_can_open_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let key = device_key(dir.path()).unwrap();
        let path = dir.path().join(FILE);
        for open in [0o640, 0o604, 0o660] {
            fs::set_permissions(&path, fs::Permissions::from_mode(open)).unwrap();
            let error = device_key(dir.path()).unwrap_err();
            assert!(matches!(error, KeyError::Exposed(_)), "{open:o}: {error}");
        }
        fs::set_permissions(&path, fs::Permissions::from_mode(0o400)).unwrap();
        assert_eq!(device_key(dir.path()).unwrap().id(), key.id());
    }

    #[test]
    fn a_damaged_key_is_not_replaced_and_not_shown() {
        let dir = tempfile::tempdir().unwrap();
        device_key(dir.path()).unwrap();
        let path = dir.path().join(FILE);
        let good = fs::read_to_string(&path).unwrap();
        let secret = good.trim_end().strip_prefix(START).unwrap();
        for bad in [
            "",
            &good[..40],
            &format!("{}\n", good.trim_end()[..good.len() - 2].to_owned()),
            &good.replace("v1", "v2"),
            &format!("{}00\n", good.trim_end()),
        ] {
            fs::write(&path, bad).unwrap();
            let error = device_key(dir.path()).unwrap_err();
            assert!(matches!(error, KeyError::Damaged(_)), "{error}");
            assert!(!format!("{error} {error:?}").contains(&secret[..8]));
            assert_eq!(fs::read_to_string(&path).unwrap(), bad);
        }
    }

    #[test]
    fn a_key_is_used_by_one_agent() {
        let dir = tempfile::tempdir().unwrap();
        device_key(dir.path()).unwrap();
        check_names(dir.path(), "alice-claude", "alice").unwrap();
        check_names(dir.path(), "alice-claude", "alice").unwrap();
        for (agent, person) in [("alice-codex", "alice"), ("alice-claude", "bob")] {
            let error = check_names(dir.path(), agent, person).unwrap_err();
            assert!(matches!(error, KeyError::OtherAgent { .. }), "{error}");
            assert!(
                error.to_string().contains("alice-claude (alice)"),
                "{error}"
            );
        }
    }

    #[test]
    fn two_processes_at_once_agree_on_the_key() {
        let dir = tempfile::tempdir().unwrap();
        let ids: Vec<_> = thread::scope(|scope| {
            let threads = [(); 8].map(|()| scope.spawn(|| device_key(dir.path()).unwrap().id()));
            threads.map(|thread| thread.join().unwrap()).into()
        });
        assert!(ids.iter().all(|id| *id == ids[0]), "{ids:?}");
    }
}
