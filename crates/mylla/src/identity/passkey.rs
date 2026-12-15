//! The passkeys of the person on this device: registration and sign-in with `webauthn-rs`, and the
//! file that keeps their public parts. A private key never leaves the authenticator.

use std::{
    fs,
    io::{self, Write},
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
};

use rand::random;
use serde::{Deserialize, Serialize};
use serde_json::json;
use webauthn_rs::{
    Webauthn, WebauthnBuilder,
    prelude::{
        AuthenticationResult, CreationChallengeResponse, Passkey, PasskeyAuthentication,
        PasskeyRegistration, PublicKeyCredential, RegisterPublicKeyCredential,
        RequestChallengeResponse, Url, Uuid,
    },
};

use super::cert::{self, CertError, DeviceCert, PasskeyCert, PublicKey, origin_fits};

/// The file in the home directory.
pub const FILE: &str = "passkeys.json";
const VERSION: u8 = 1;
/// How long the browser may take, in milliseconds. The challenge itself expires with its ceremony.
const TIMEOUT_MS: u32 = 300_000;
/// The longest label.
const MAX_LABEL: usize = 64;

#[derive(Debug, thiserror::Error)]
pub enum PasskeyError {
    #[error("cannot use {0}: {1}")]
    Io(PathBuf, #[source] io::Error),
    #[error(
        "{0} is damaged; it holds only public keys, so it is safe to move it aside and register \
         the passkeys again"
    )]
    Damaged(PathBuf),
    #[error("passkeys are not set up right: {0}")]
    Config(String),
    #[error("the passkey was refused: {0}")]
    Refused(String),
    #[error("no passkey here is called {0}")]
    NotFound(String),
    #[error("{0} names more than one passkey; give more of its id")]
    Ambiguous(String),
    #[error("this passkey is registered already")]
    Known,
    #[error("passkeys of this kind cannot sign certificates that others can check")]
    Algorithm,
    #[error("no passkey is registered for {0} here; register one with `mylla passkey register`")]
    None(String),
}

/// A registered passkey: its public parts only.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Entry {
    pub label: String,
    pub added_ms: i64,
    #[serde(default)]
    pub used_ms: Option<i64>,
    /// The relying party and the page that it was registered at.
    pub rp_id: String,
    pub origin: String,
    /// The highest signature counter that it has shown, in sign-ins and certificates.
    #[serde(default)]
    pub counter: u32,
    pub passkey: Passkey,
}

impl Entry {
    /// A short id for people.
    pub fn id(&self) -> String {
        cert::fingerprint(self.passkey.cred_id())
    }

    fn credential(&self) -> &[u8] {
        self.passkey.cred_id()
    }

    pub fn key(&self) -> Option<PublicKey> {
        PublicKey::from_cose(self.passkey.get_public_key())
    }

    /// Notes a signature with `counter`. A counter that does not go up, where the passkey keeps
    /// one, may come from a copy of the passkey (WebAuthn §7.2, step 21), and is refused.
    fn count(&mut self, counter: u32, now_ms: i64) -> Result<(), PasskeyError> {
        if (counter > 0 || self.counter > 0) && counter <= self.counter {
            return Err(PasskeyError::Refused(
                "its signature counter went back, so it may have been copied".into(),
            ));
        }
        self.counter = counter;
        self.used_ms = Some(now_ms);
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
struct Stored {
    v: u8,
    /// The WebAuthn user handle of the person on this device.
    user: Uuid,
    keys: Vec<Entry>,
}

/// The passkeys of this device's person, in `passkeys.json` in the home directory.
pub struct Passkeys {
    path: PathBuf,
    user: Uuid,
    keys: Vec<Entry>,
}

impl Passkeys {
    pub fn load(home: &Path) -> Result<Self, PasskeyError> {
        let path = home.join(FILE);
        match fs::read(&path) {
            Ok(bytes) => {
                let stored: Stored = serde_json::from_slice(&bytes)
                    .ok()
                    .filter(|stored: &Stored| stored.v == VERSION)
                    .ok_or_else(|| PasskeyError::Damaged(path.clone()))?;
                Ok(Self {
                    path,
                    user: stored.user,
                    keys: stored.keys,
                })
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Self {
                path,
                user: Uuid::from_bytes(random()),
                keys: Vec::new(),
            }),
            Err(error) => Err(PasskeyError::Io(path, error)),
        }
    }

    pub fn keys(&self) -> &[Entry] {
        &self.keys
    }

    /// The passkeys that can be used with `rp`.
    fn usable(&self, rp: &Rp) -> Vec<&Entry> {
        let usable = self.keys.iter().filter(|e| e.rp_id == rp.rp_id);
        usable.collect()
    }

    fn get_mut(&mut self, credential: &[u8]) -> Option<&mut Entry> {
        self.keys.iter_mut().find(|e| e.credential() == credential)
    }

    /// The passkey whose id starts with `name`, or whose label is `name`.
    pub fn find(&self, name: &str) -> Result<&Entry, PasskeyError> {
        let by_label: Vec<_> = self.keys.iter().filter(|e| e.label == name).collect();
        let found = match by_label.as_slice() {
            [] => self
                .keys
                .iter()
                .filter(|e| !name.is_empty() && e.id().starts_with(name))
                .collect(),
            _ => by_label,
        };
        match found.as_slice() {
            [entry] => Ok(entry),
            [] => Err(PasskeyError::NotFound(name.into())),
            _ => Err(PasskeyError::Ambiguous(name.into())),
        }
    }

    pub fn add(&mut self, entry: Entry) -> Result<(), PasskeyError> {
        if self.get_mut(entry.credential()).is_some() {
            return Err(PasskeyError::Known);
        }
        self.keys.push(entry);
        self.save()
    }

    /// Removes the passkey that [`find`](Self::find) finds.
    pub fn remove(&mut self, name: &str) -> Result<Entry, PasskeyError> {
        let id = self.find(name)?.id();
        let at = self.keys.iter().position(|e| e.id() == id);
        let entry = self.keys.remove(at.expect("found"));
        if let Err(error) = self.save() {
            self.keys.push(entry);
            return Err(error);
        }
        Ok(entry)
    }

    /// Writes the file anew, readable by this user only. The keys in it are public, but the file
    /// says who may vouch for devices here.
    fn save(&self) -> Result<(), PasskeyError> {
        let io = |error| PasskeyError::Io(self.path.clone(), error);
        let stored = Stored {
            v: VERSION,
            user: self.user,
            keys: self.keys.clone(),
        };
        let text = serde_json::to_vec_pretty(&stored).map_err(|e| io(io::Error::other(e)))?;
        let dir = self.path.parent().unwrap_or(Path::new("."));
        let mut file = tempfile::NamedTempFile::new_in(dir).map_err(io)?;
        file.as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))
            .map_err(io)?;
        file.write_all(&text).map_err(io)?;
        file.as_file().sync_all().map_err(io)?;
        file.persist(&self.path).map_err(|e| io(e.error))?;
        Ok(())
    }
}

/// The relying party of this device: the page at `origin`, for passkeys of `rp_id`.
#[derive(Clone)]
pub struct Rp {
    webauthn: Webauthn,
    pub rp_id: String,
    pub origin: String,
}

impl Rp {
    pub fn new(rp_id: &str, origin: &str) -> Result<Self, PasskeyError> {
        if !origin_fits(origin, rp_id) {
            return Err(PasskeyError::Config(format!(
                "a browser does not let {origin} use passkeys of {rp_id}"
            )));
        }
        let url = Url::parse(origin).map_err(|e| PasskeyError::Config(e.to_string()))?;
        let webauthn = WebauthnBuilder::new(rp_id, &url)
            .and_then(|builder| builder.rp_name("Mylla").build())
            .map_err(|e| PasskeyError::Config(e.to_string()))?;
        Ok(Self {
            webauthn,
            rp_id: rp_id.into(),
            origin: origin.into(),
        })
    }

    /// Starts a registration for `person`. A passkey that is registered already is not made
    /// again.
    pub fn start_register(
        &self,
        keys: &Passkeys,
        person: &str,
    ) -> Result<(CreationChallengeResponse, PasskeyRegistration), PasskeyError> {
        let known = keys
            .keys
            .iter()
            .map(|e| e.passkey.cred_id().clone())
            .collect();
        let name = match person {
            "" => "mylla",
            person => person,
        };
        self.webauthn
            .start_passkey_registration(keys.user, name, name, Some(known))
            .map_err(|e| PasskeyError::Refused(e.to_string()))
    }

    /// Checks what the browser sent, and gives the passkey to store.
    pub fn finish_register(
        &self,
        reply: &RegisterPublicKeyCredential,
        state: &PasskeyRegistration,
        label: &str,
        now_ms: i64,
    ) -> Result<Entry, PasskeyError> {
        let passkey = self
            .webauthn
            .finish_passkey_registration(reply, state)
            .map_err(|e| PasskeyError::Refused(e.to_string()))?;
        // Certificates have to be checked by every peer with our own verifier.
        if PublicKey::from_cose(passkey.get_public_key()).is_none() {
            return Err(PasskeyError::Algorithm);
        }
        Ok(Entry {
            label: label_or(label, now_ms),
            added_ms: now_ms,
            used_ms: None,
            rp_id: self.rp_id.clone(),
            origin: self.origin.clone(),
            counter: 0,
            passkey,
        })
    }

    pub fn start_login(
        &self,
        keys: &Passkeys,
        person: &str,
    ) -> Result<(RequestChallengeResponse, PasskeyAuthentication), PasskeyError> {
        let usable: Vec<_> = keys
            .usable(self)
            .into_iter()
            .map(|e| e.passkey.clone())
            .collect();
        if usable.is_empty() {
            return Err(PasskeyError::None(person.into()));
        }
        self.webauthn
            .start_passkey_authentication(&usable)
            .map_err(|e| PasskeyError::Refused(e.to_string()))
    }

    /// Checks a sign-in: the origin, the RP ID hash, user verification, the signature and the
    /// counter. Returns the passkey's id.
    pub fn finish_login(
        &self,
        keys: &mut Passkeys,
        reply: &PublicKeyCredential,
        state: &PasskeyAuthentication,
        now_ms: i64,
    ) -> Result<String, PasskeyError> {
        let result: AuthenticationResult = self
            .webauthn
            .finish_passkey_authentication(reply, state)
            .map_err(|e| PasskeyError::Refused(e.to_string()))?;
        if !result.user_verified() {
            return Err(PasskeyError::Refused(
                "the passkey did not verify who used it".into(),
            ));
        }
        let entry = keys
            .get_mut(result.cred_id())
            .ok_or_else(|| PasskeyError::NotFound("the passkey that was used".into()))?;
        entry.count(result.counter(), now_ms)?;
        entry.passkey.update_credential(&result);
        let id = entry.id();
        keys.save()?;
        Ok(id)
    }

    /// What the browser asks the passkey for, to sign `cert`.
    pub fn certify_options(
        &self,
        keys: &Passkeys,
        person: &str,
        cert: &DeviceCert,
    ) -> Result<serde_json::Value, PasskeyError> {
        let usable = keys.usable(self);
        if usable.is_empty() {
            return Err(PasskeyError::None(person.into()));
        }
        let encode = |bytes: &[u8]| data_encoding::BASE64URL_NOPAD.encode(bytes);
        let allow: Vec<_> = usable
            .iter()
            .map(|e| json!({"type": "public-key", "id": encode(e.credential())}))
            .collect();
        Ok(json!({
            "publicKey": {
                "challenge": encode(&cert.challenge()),
                "timeout": TIMEOUT_MS,
                "rpId": self.rp_id,
                "allowCredentials": allow,
                "userVerification": "required",
            }
        }))
    }

    /// Checks the passkey's signature over `cert` as a peer will, and also that it came from
    /// this page, and that the counter went up.
    pub fn finish_certify(
        &self,
        keys: &mut Passkeys,
        cert: &DeviceCert,
        reply: &PublicKeyCredential,
        now_ms: i64,
    ) -> Result<PasskeyCert, PasskeyError> {
        let entry = keys
            .get_mut(&reply.raw_id)
            .filter(|entry| entry.rp_id == self.rp_id)
            .ok_or_else(|| PasskeyError::NotFound("the passkey that was used".into()))?;
        let key = entry.key().ok_or(PasskeyError::Algorithm)?;
        let signed = PasskeyCert {
            cert: cert.encode(),
            credential: reply.raw_id.clone(),
            key,
            rp_id: self.rp_id.clone(),
            origin: self.origin.clone(),
            authenticator_data: reply.response.authenticator_data.clone(),
            client_data_json: reply.response.client_data_json.clone(),
            signature: reply.response.signature.clone(),
        };
        let checked = signed
            .check(Some((&self.rp_id, &self.origin)))
            .map_err(|error: CertError| PasskeyError::Refused(error.to_string()))?;
        entry.count(checked.counter, now_ms)?;
        keys.save()?;
        Ok(signed)
    }
}

fn label_or(label: &str, now_ms: i64) -> String {
    let label: String = label
        .chars()
        .filter(|c| !c.is_control())
        .take(MAX_LABEL)
        .collect();
    match label.trim() {
        "" => format!("passkey {}", now_ms / 1000),
        label => label.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use mylla_core::{
        id::{FolderId, Hash},
        member::Role,
        op::DeviceKey,
    };
    use webauthn_authenticator_rs::{WebauthnAuthenticator, softpasskey::SoftPasskey};

    use super::*;
    use crate::identity::cert::{VERSION as CERT_VERSION, tests::sign};

    const RP: &str = "localhost";
    const ORIGIN: &str = "http://localhost:47913";

    fn url(origin: &str) -> Url {
        Url::parse(origin).unwrap()
    }

    /// A passkey registered in `keys` through `rp`.
    fn register(rp: &Rp, keys: &mut Passkeys, soft: &mut SoftPasskey) -> String {
        let (options, state) = rp.start_register(keys, "alice").unwrap();
        let reply = soft.do_registration(url(&rp.origin), options).unwrap();
        let entry = rp.finish_register(&reply, &state, "laptop", 1).unwrap();
        let id = entry.id();
        keys.add(entry).unwrap();
        id
    }

    #[test]
    fn register_and_sign_in_and_the_file_keeps_only_public_keys() {
        let dir = tempfile::tempdir().unwrap();
        let rp = Rp::new(RP, ORIGIN).unwrap();
        let mut keys = Passkeys::load(dir.path()).unwrap();
        let mut soft = SoftPasskey::new(true);
        let id = register(&rp, &mut keys, &mut soft);

        let (options, state) = rp.start_login(&keys, "alice").unwrap();
        let reply = soft.do_authentication(url(ORIGIN), options).unwrap();
        assert_eq!(rp.finish_login(&mut keys, &reply, &state, 2).unwrap(), id);

        let path = dir.path().join(FILE);
        assert_eq!(
            fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );
        let again = Passkeys::load(dir.path()).unwrap();
        assert_eq!(again.keys().len(), 1);
        assert_eq!(again.keys()[0].label, "laptop");
        assert_eq!(again.keys()[0].used_ms, Some(2));
        assert_eq!(again.user, keys.user);
        let text = fs::read_to_string(&path).unwrap();
        assert!(!text.to_lowercase().contains("private"), "{text}");
    }

    #[test]
    fn a_reply_from_another_page_or_relying_party_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let rp = Rp::new(RP, ORIGIN).unwrap();
        let mut keys = Passkeys::load(dir.path()).unwrap();
        let mut soft = SoftPasskey::new(true);

        // Registration from another origin.
        let (options, state) = rp.start_register(&keys, "alice").unwrap();
        let reply = soft
            .do_registration(url("http://localhost:1"), options)
            .unwrap();
        let error = rp.finish_register(&reply, &state, "", 1).unwrap_err();
        assert!(matches!(error, PasskeyError::Refused(_)), "{error}");

        register(&rp, &mut keys, &mut soft);
        let (options, state) = rp.start_login(&keys, "alice").unwrap();
        let reply = soft
            .do_authentication(url("http://localhost:1"), options)
            .unwrap();
        let error = rp.finish_login(&mut keys, &reply, &state, 2).unwrap_err();
        assert!(matches!(error, PasskeyError::Refused(_)), "{error}");

        // Another page, which asks for its own relying party.
        let (mut options, state) = rp.start_register(&keys, "alice").unwrap();
        options.public_key.rp.id = "example.com".into();
        let reply = SoftPasskey::new(true)
            .do_registration(url("https://example.com"), options)
            .unwrap();
        let error = rp.finish_register(&reply, &state, "", 1).unwrap_err();
        assert!(matches!(error, PasskeyError::Refused(_)), "{error}");
        assert_eq!(keys.keys().len(), 1);
    }

    #[test]
    fn a_challenge_counts_once() {
        let dir = tempfile::tempdir().unwrap();
        let rp = Rp::new(RP, ORIGIN).unwrap();
        let mut keys = Passkeys::load(dir.path()).unwrap();
        let mut soft = SoftPasskey::new(true);
        register(&rp, &mut keys, &mut soft);
        let (options, state) = rp.start_login(&keys, "alice").unwrap();
        let reply = soft.do_authentication(url(ORIGIN), options).unwrap();
        rp.finish_login(&mut keys, &reply, &state, 2).unwrap();
        // The same reply again: the counter has not gone up.
        let error = rp.finish_login(&mut keys, &reply, &state, 3).unwrap_err();
        assert!(matches!(error, PasskeyError::Refused(_)), "{error}");
        // The reply to one challenge does not answer another.
        let (_, other_state) = rp.start_login(&keys, "alice").unwrap();
        let error = rp
            .finish_login(&mut keys, &reply, &other_state, 4)
            .unwrap_err();
        assert!(matches!(error, PasskeyError::Refused(_)), "{error}");
    }

    #[test]
    fn a_sign_in_without_user_verification_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let rp = Rp::new(RP, ORIGIN).unwrap();
        let mut keys = Passkeys::load(dir.path()).unwrap();
        let mut soft = SoftPasskey::new(true);
        register(&rp, &mut keys, &mut soft);
        let (mut options, state) = rp.start_login(&keys, "alice").unwrap();
        // A client that does not ask for it, and an authenticator that does not do it.
        options.public_key.user_verification =
            serde_json::from_value(json!("discouraged")).unwrap();
        let reply = soft.do_authentication(url(ORIGIN), options).unwrap();
        assert_eq!(reply.response.authenticator_data[32] & 0x04, 0);
        let error = rp.finish_login(&mut keys, &reply, &state, 2).unwrap_err();
        assert!(matches!(error, PasskeyError::Refused(_)), "{error}");
    }

    /// A passkey that does not verify who uses it is not registered: it could not make anyone
    /// present, nor vouch for a device.
    #[test]
    fn a_registration_without_user_verification_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let rp = Rp::new(RP, ORIGIN).unwrap();
        let keys = Passkeys::load(dir.path()).unwrap();
        let (mut options, state) = rp.start_register(&keys, "alice").unwrap();
        // A client that does not ask for it, and an authenticator that does not do it.
        let selection = options.public_key.authenticator_selection.as_mut().unwrap();
        selection.user_verification = serde_json::from_value(json!("discouraged")).unwrap();
        let reply = SoftPasskey::new(true)
            .do_registration(url(ORIGIN), options)
            .unwrap();
        let error = rp.finish_register(&reply, &state, "", 1).unwrap_err();
        assert!(matches!(error, PasskeyError::Refused(_)), "{error}");
        assert!(keys.keys().is_empty());
    }

    #[test]
    fn a_certificate_is_signed_once_and_checked_like_a_peer_does() {
        let dir = tempfile::tempdir().unwrap();
        let rp = Rp::new(RP, ORIGIN).unwrap();
        let mut keys = Passkeys::load(dir.path()).unwrap();
        let mut soft = SoftPasskey::new(true);
        register(&rp, &mut keys, &mut soft);
        let cert = DeviceCert {
            v: CERT_VERSION,
            folder: FolderId(Hash([1; 32])),
            device: DeviceKey::from_bytes(&[2; 32]).id(),
            agent: "alice-codex".into(),
            person: "alice".into(),
            role: Role::Writer,
            issued_ms: 5,
            nonce: [3; 16],
        };
        let options = rp.certify_options(&keys, "alice", &cert).unwrap();
        let challenge = options["publicKey"]["challenge"].as_str().unwrap();
        let challenge = data_encoding::BASE64URL_NOPAD
            .decode(challenge.as_bytes())
            .unwrap();
        let credential = keys.keys()[0].credential().to_vec();
        let reply = sign(&mut soft, &credential, RP, ORIGIN, &challenge, true);
        let signed = rp.finish_certify(&mut keys, &cert, &reply, 6).unwrap();
        assert_eq!(signed.check(None).unwrap().cert, cert);
        // Again, the counter has not gone up.
        let error = rp.finish_certify(&mut keys, &cert, &reply, 7).unwrap_err();
        assert!(matches!(error, PasskeyError::Refused(_)), "{error}");
        // A signature over another certificate.
        let mut other = cert.clone();
        other.agent = "eve".into();
        let reply = sign(&mut soft, &credential, RP, ORIGIN, &challenge, true);
        let error = rp.finish_certify(&mut keys, &other, &reply, 8).unwrap_err();
        assert!(matches!(error, PasskeyError::Refused(_)), "{error}");
        // Without user verification.
        let reply = sign(&mut soft, &credential, RP, ORIGIN, &cert.challenge(), false);
        let error = rp.finish_certify(&mut keys, &cert, &reply, 9).unwrap_err();
        assert!(matches!(error, PasskeyError::Refused(_)), "{error}");
    }

    #[test]
    fn passkeys_are_found_by_label_or_id_and_removed() {
        let dir = tempfile::tempdir().unwrap();
        let rp = Rp::new(RP, ORIGIN).unwrap();
        let mut keys = Passkeys::load(dir.path()).unwrap();
        let mut soft = SoftPasskey::new(true);
        let id = register(&rp, &mut keys, &mut soft);
        assert_eq!(keys.find("laptop").unwrap().id(), id);
        assert_eq!(keys.find(&id[..6]).unwrap().id(), id);
        assert!(matches!(keys.find(""), Err(PasskeyError::NotFound(_))));
        register(&rp, &mut keys, &mut SoftPasskey::new(true));
        assert!(matches!(
            keys.find("laptop"),
            Err(PasskeyError::Ambiguous(_))
        ));
        keys.remove(&id).unwrap();
        assert_eq!(Passkeys::load(dir.path()).unwrap().keys().len(), 1);
    }

    #[test]
    fn an_origin_that_does_not_fit_is_refused() {
        assert!(matches!(
            Rp::new("localhost", "http://127.0.0.1:47913"),
            Err(PasskeyError::Config(_))
        ));
        assert!(Rp::new("example.com", "https://mylla.example.com").is_ok());
    }

    #[test]
    fn labels_are_plain() {
        assert_eq!(label_or("  ", 5000), "passkey 5");
        assert_eq!(label_or("a\u{1b}[2Jb", 0), "a[2Jb");
        assert_eq!(label_or(&"x".repeat(100), 0).len(), MAX_LABEL);
    }
}
