//! Device certificates that a person's passkey signs, and the check that any peer can run offline.
//!
//! A [`DeviceCert`] says "this device is this agent of mine, in this folder". The passkey signs a
//! WebAuthn assertion whose challenge is the hash of the encoded certificate, so no other challenge
//! can stand for it. `webauthn-rs` always picks its own random challenge, so this module checks the
//! assertion itself, in the order of WebAuthn §7.2: the type, the challenge, the origin, the hash of
//! the RP ID, user presence and user verification, and then the signature.
//!
//! Nothing here needs the Myllra server or the network: the certificate carries the public key of the
//! passkey, and the member who introduces it vouches that the key is that person's.

use data_encoding::BASE64URL_NOPAD;
use mylla_core::{
    id::{DeviceId, FolderId, Hash},
    member::Role,
};
use ring::{digest, signature};
use serde::{Deserialize, Serialize};
use webauthn_rs::prelude::{COSEAlgorithm, COSEKey, COSEKeyType, ECDSACurve, EDDSACurve, Url};

/// The version of [`DeviceCert`].
pub const VERSION: u8 = 1;
/// Names what the challenge is the hash of.
const CONTEXT: &str = "mylla 2026-12-15 device certificate";

/// Flags in the authenticator data (WebAuthn §6.1).
const USER_PRESENT: u8 = 0x01;
const USER_VERIFIED: u8 = 0x04;

/// Limits for what a peer can make us read (decision D13).
const MAX_NAME: usize = 128;
const MAX_CREDENTIAL: usize = 1023;
const MAX_AUTH_DATA: usize = 1024;
const MAX_CLIENT_DATA: usize = 4096;
const MAX_SIGNATURE: usize = 1024;
/// An RS256 key of 8192 bits, the largest that is checked: a modulus of 1024 bytes, one more if a
/// zero leads it, and an exponent.
const MAX_KEY: usize = 1100;
const MAX_ORIGIN: usize = 512;

/// What a person's passkey vouches for. Encoded with postcard, which gives one encoding per value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DeviceCert {
    pub v: u8,
    pub folder: FolderId,
    pub device: DeviceId,
    pub agent: String,
    pub person: String,
    pub role: Role,
    /// When it was made, for people to read.
    pub issued_ms: i64,
    /// Makes every challenge new, also for the same device twice.
    pub nonce: [u8; 16],
}

impl DeviceCert {
    pub fn encode(&self) -> Vec<u8> {
        postcard::to_stdvec(self).expect("writing to memory")
    }

    /// Reads a certificate. `None` unless encoding it again gives the same bytes, so that one
    /// certificate has one encoding and one challenge.
    pub fn decode(bytes: &[u8]) -> Option<Self> {
        let cert: Self = postcard::from_bytes(bytes).ok()?;
        let fits = cert.v == VERSION
            && cert.agent.len() <= MAX_NAME
            && cert.person.len() <= MAX_NAME
            && cert.encode() == bytes;
        fits.then_some(cert)
    }

    /// The challenge that the passkey signs: the hash of the encoded certificate.
    pub fn challenge(&self) -> [u8; 32] {
        challenge(&self.encode())
    }
}

fn challenge(encoded: &[u8]) -> [u8; 32] {
    Hash::of_record(CONTEXT, encoded).0
}

/// The public key of a passkey, in the forms that `webauthn-rs` registers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PublicKey {
    /// ECDSA with P-256 and SHA-256: the uncompressed point, 65 bytes.
    Es256(Vec<u8>),
    /// ECDSA with P-384 and SHA-384: the uncompressed point, 97 bytes.
    Es384(Vec<u8>),
    /// RSA PKCS#1 v1.5 with SHA-256, 2048 bits or more.
    Rs256 {
        n: Vec<u8>,
        e: Vec<u8>,
    },
    Ed25519([u8; 32]),
}

impl PublicKey {
    /// `None` for a kind of key that we cannot check.
    pub fn from_cose(key: &COSEKey) -> Option<Self> {
        let point = |x: &[u8], y: &[u8]| [&[4u8][..], x, y].concat();
        match (&key.type_, &key.key) {
            (COSEAlgorithm::ES256, COSEKeyType::EC_EC2(ec))
                if ec.curve == ECDSACurve::SECP256R1 =>
            {
                Some(Self::Es256(point(&ec.x, &ec.y)))
            }
            (COSEAlgorithm::ES384, COSEKeyType::EC_EC2(ec))
                if ec.curve == ECDSACurve::SECP384R1 =>
            {
                Some(Self::Es384(point(&ec.x, &ec.y)))
            }
            (COSEAlgorithm::RS256, COSEKeyType::RSA(rsa)) => Some(Self::Rs256 {
                n: rsa.n.to_vec(),
                e: rsa.e.to_vec(),
            }),
            (COSEAlgorithm::EDDSA, COSEKeyType::EC_OKP(okp))
                if okp.curve == EDDSACurve::ED25519 =>
            {
                Some(Self::Ed25519(okp.x.as_slice().try_into().ok()?))
            }
            _ => None,
        }
    }

    fn len(&self) -> usize {
        match self {
            Self::Es256(key) | Self::Es384(key) => key.len(),
            Self::Rs256 { n, e } => n.len() + e.len(),
            Self::Ed25519(key) => key.len(),
        }
    }

    fn verifies(&self, message: &[u8], sig: &[u8]) -> bool {
        let checked = match self {
            Self::Es256(key) => {
                signature::UnparsedPublicKey::new(&signature::ECDSA_P256_SHA256_ASN1, key)
                    .verify(message, sig)
            }
            Self::Es384(key) => {
                signature::UnparsedPublicKey::new(&signature::ECDSA_P384_SHA384_ASN1, key)
                    .verify(message, sig)
            }
            Self::Rs256 { n, e } => signature::RsaPublicKeyComponents { n, e }.verify(
                &signature::RSA_PKCS1_2048_8192_SHA256,
                message,
                sig,
            ),
            Self::Ed25519(key) => {
                signature::UnparsedPublicKey::new(&signature::ED25519, key).verify(message, sig)
            }
        };
        checked.is_ok()
    }
}

/// A [`DeviceCert`] with the assertion of the passkey that signed it.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PasskeyCert {
    /// The encoded [`DeviceCert`], byte for byte as it was signed.
    pub cert: Vec<u8>,
    /// The id of the passkey.
    pub credential: Vec<u8>,
    pub key: PublicKey,
    /// The relying party that the passkey belongs to, such as `localhost`.
    pub rp_id: String,
    /// The page that asked for the signature, such as `http://localhost:47913`.
    pub origin: String,
    pub authenticator_data: Vec<u8>,
    pub client_data_json: Vec<u8>,
    pub signature: Vec<u8>,
}

/// What a checked certificate says.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Checked {
    pub cert: DeviceCert,
    /// The signature counter of the passkey, 0 if it keeps none.
    pub counter: u32,
}

/// Why a certificate does not hold.
#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum CertError {
    #[error("the certificate is damaged or of another version")]
    Damaged,
    #[error("the passkey did not sign a sign-in")]
    Type,
    #[error("the passkey signed another challenge")]
    Challenge,
    #[error("the passkey was asked by another page")]
    Origin,
    #[error("the passkey belongs to another relying party")]
    RpId,
    #[error("nobody touched the passkey")]
    NotPresent,
    #[error("the passkey did not verify who used it")]
    NotVerified,
    #[error("the signature does not hold")]
    Signature,
}

/// What the client says it signed (WebAuthn §5.8.1). Other fields are ignored.
#[derive(Deserialize)]
struct ClientData {
    #[serde(rename = "type")]
    type_: String,
    challenge: String,
    origin: String,
    #[serde(rename = "crossOrigin", default)]
    cross_origin: bool,
}

impl PasskeyCert {
    /// Checks the certificate on its own, as any peer can. `expected` is the relying party and the
    /// page of this device, when it is the one that asked for the signature.
    pub fn check(&self, expected: Option<(&str, &str)>) -> Result<Checked, CertError> {
        let fits = self.credential.len() <= MAX_CREDENTIAL
            && self.key.len() <= MAX_KEY
            && self.rp_id.len() <= MAX_ORIGIN
            && self.origin.len() <= MAX_ORIGIN
            && self.authenticator_data.len() <= MAX_AUTH_DATA
            && self.client_data_json.len() <= MAX_CLIENT_DATA
            && self.signature.len() <= MAX_SIGNATURE;
        if !fits {
            return Err(CertError::Damaged);
        }
        let cert = DeviceCert::decode(&self.cert).ok_or(CertError::Damaged)?;
        let client: ClientData =
            serde_json::from_slice(&self.client_data_json).map_err(|_| CertError::Damaged)?;
        if client.type_ != "webauthn.get" {
            return Err(CertError::Type);
        }
        if client.challenge != BASE64URL_NOPAD.encode(&challenge(&self.cert)) {
            return Err(CertError::Challenge);
        }
        if client.cross_origin
            || !same_origin(&client.origin, &self.origin)
            || !origin_fits(&self.origin, &self.rp_id)
        {
            return Err(CertError::Origin);
        }
        if let Some((rp_id, origin)) = expected {
            if self.origin != origin {
                return Err(CertError::Origin);
            }
            if self.rp_id != rp_id {
                return Err(CertError::RpId);
            }
        }
        let data = &self.authenticator_data;
        // RP ID hash, flags and counter.
        if data.len() < 37 {
            return Err(CertError::Damaged);
        }
        if data[..32] != *digest::digest(&digest::SHA256, self.rp_id.as_bytes()).as_ref() {
            return Err(CertError::RpId);
        }
        let flags = data[32];
        if flags & USER_PRESENT == 0 {
            return Err(CertError::NotPresent);
        }
        if flags & USER_VERIFIED == 0 {
            return Err(CertError::NotVerified);
        }
        let counter = u32::from_be_bytes(data[33..37].try_into().expect("4 bytes"));
        let client_hash = digest::digest(&digest::SHA256, &self.client_data_json);
        let signed = [data.as_slice(), client_hash.as_ref()].concat();
        if !self.key.verifies(&signed, &self.signature) {
            return Err(CertError::Signature);
        }
        Ok(Checked { cert, counter })
    }

    /// A short name for the passkey, for people.
    pub fn fingerprint(&self) -> String {
        fingerprint(&self.credential)
    }
}

/// A short name for a passkey's id, for people: the start of its hash.
pub fn fingerprint(credential: &[u8]) -> String {
    Hash::of(credential).to_string()[..12].to_owned()
}

/// Whether two texts name the same origin. Clients differ in whether a `/` ends it.
fn same_origin(a: &str, b: &str) -> bool {
    match (Url::parse(a), Url::parse(b)) {
        (Ok(a), Ok(b)) => a.origin() == b.origin() && a.origin().is_tuple(),
        _ => false,
    }
}

/// Whether a browser would let a page at `origin` use passkeys of `rp_id`: a secure page whose host
/// is the RP ID or below it.
pub fn origin_fits(origin: &str, rp_id: &str) -> bool {
    let Ok(url) = Url::parse(origin) else {
        return false;
    };
    let Some(host) = url.domain() else {
        return false;
    };
    let below = host == rp_id || host.ends_with(&format!(".{rp_id}"));
    let secure = url.scheme() == "https" || (url.scheme() == "http" && host == "localhost");
    // An origin has no path, query or user.
    let plain = url.path() == "/" && url.query().is_none() && url.username().is_empty();
    below && secure && plain && !rp_id.is_empty() && origin == url.origin().ascii_serialization()
}

#[cfg(test)]
pub(crate) mod tests {
    use mylla_core::op::DeviceKey;
    use serde_json::json;
    use webauthn_authenticator_rs::{WebauthnAuthenticator, softpasskey::SoftPasskey};
    use webauthn_rs::prelude::{RequestChallengeResponse, WebauthnBuilder};

    use super::*;

    pub const RP: &str = "localhost";
    pub const ORIGIN: &str = "http://localhost:47913";

    pub fn cert() -> DeviceCert {
        DeviceCert {
            v: VERSION,
            folder: FolderId(Hash([7; 32])),
            device: DeviceKey::from_bytes(&[2; 32]).id(),
            agent: "alice-codex".into(),
            person: "alice".into(),
            role: Role::Writer,
            issued_ms: 1_765_800_000_000,
            nonce: [9; 16],
        }
    }

    /// A software passkey, registered at `rp` from `origin`, and its public key.
    pub fn passkey(rp: &str, origin: &str) -> (SoftPasskey, Vec<u8>, PublicKey) {
        let origin = Url::parse(origin).unwrap();
        let webauthn = WebauthnBuilder::new(rp, &origin).unwrap().build().unwrap();
        let mut soft = SoftPasskey::new(true);
        let (options, state) = webauthn
            .start_passkey_registration(Default::default(), "alice", "alice", None)
            .unwrap();
        let reply = soft.do_registration(origin, options).unwrap();
        let passkey = webauthn
            .finish_passkey_registration(&reply, &state)
            .unwrap();
        let key = PublicKey::from_cose(passkey.get_public_key()).unwrap();
        (soft, passkey.cred_id().to_vec(), key)
    }

    /// What a browser at `origin` gets from the passkey for `challenge`.
    pub fn sign(
        soft: &mut SoftPasskey,
        credential: &[u8],
        rp: &str,
        origin: &str,
        challenge: &[u8],
        verify: bool,
    ) -> webauthn_rs::prelude::PublicKeyCredential {
        let options: RequestChallengeResponse = serde_json::from_value(json!({
            "publicKey": {
                "challenge": BASE64URL_NOPAD.encode(challenge),
                "rpId": rp,
                "allowCredentials": [{"type": "public-key", "id": BASE64URL_NOPAD.encode(credential)}],
                "userVerification": if verify { "required" } else { "discouraged" },
            }
        }))
        .unwrap();
        soft.do_authentication(Url::parse(origin).unwrap(), options)
            .unwrap()
    }

    pub fn signed(cert: &DeviceCert, rp: &str, origin: &str, verify: bool) -> PasskeyCert {
        let (mut soft, credential, key) = passkey(rp, origin);
        let reply = sign(
            &mut soft,
            &credential,
            rp,
            origin,
            &cert.challenge(),
            verify,
        );
        PasskeyCert {
            cert: cert.encode(),
            credential,
            key,
            rp_id: rp.into(),
            origin: origin.into(),
            authenticator_data: reply.response.authenticator_data,
            client_data_json: reply.response.client_data_json,
            signature: reply.response.signature,
        }
    }

    #[test]
    fn a_signed_certificate_is_checked_offline() {
        let signed = signed(&cert(), RP, ORIGIN, true);
        let checked = signed.check(None).unwrap();
        assert_eq!(checked.cert, cert());
        assert!(checked.counter > 0);
        assert_eq!(signed.check(Some((RP, ORIGIN))).unwrap(), checked);
        assert_eq!(signed.fingerprint().len(), 12);
    }

    #[test]
    fn a_changed_certificate_does_not_hold() {
        let good = signed(&cert(), RP, ORIGIN, true);
        // Another device in the certificate: the challenge differs.
        let mut other = cert();
        other.device = DeviceKey::from_bytes(&[3; 32]).id();
        let swapped = PasskeyCert {
            cert: other.encode(),
            ..good.clone()
        };
        assert_eq!(swapped.check(None), Err(CertError::Challenge));
        // A changed signature, authenticator data or key.
        let mut bad = good.clone();
        *bad.signature.last_mut().unwrap() ^= 1;
        assert_eq!(bad.check(None), Err(CertError::Signature));
        let mut bad = good.clone();
        bad.authenticator_data[36] ^= 1;
        assert_eq!(bad.check(None), Err(CertError::Signature));
        let (_, _, other_key) = passkey(RP, ORIGIN);
        let bad = PasskeyCert {
            key: other_key,
            ..good.clone()
        };
        assert_eq!(bad.check(None), Err(CertError::Signature));
        // Bytes after the end, or a field that is too long.
        let mut bad = good.clone();
        bad.cert.push(0);
        assert_eq!(bad.check(None), Err(CertError::Damaged));
        let bad = PasskeyCert {
            signature: vec![0; 2000],
            ..good
        };
        assert_eq!(bad.check(None), Err(CertError::Damaged));
    }

    #[test]
    fn origin_and_rp_id_are_checked() {
        let good = signed(&cert(), RP, ORIGIN, true);
        assert_eq!(
            good.check(Some((RP, "http://localhost:1"))),
            Err(CertError::Origin)
        );
        // The page claims another origin than the one in what the passkey signed.
        let other = PasskeyCert {
            origin: "http://localhost:1".into(),
            ..good.clone()
        };
        assert_eq!(other.check(None), Err(CertError::Origin));
        // Signed for a relying party below another one, from a page that may use both.
        let sub = "https://a.example.com";
        let other_rp = signed(&cert(), "a.example.com", sub, true);
        let claimed = PasskeyCert {
            rp_id: "example.com".into(),
            ..other_rp.clone()
        };
        assert_eq!(claimed.check(None), Err(CertError::RpId));
        assert_eq!(
            other_rp.check(Some(("example.com", sub))),
            Err(CertError::RpId)
        );
        // A page that a browser would not let use the RP ID.
        let elsewhere = PasskeyCert {
            origin: "https://example.com".into(),
            ..good
        };
        assert_eq!(elsewhere.check(None), Err(CertError::Origin));
    }

    /// An RS256 key of 8192 bits is not too long to be checked.
    #[test]
    fn the_largest_rsa_key_fits() {
        let good = signed(&cert(), RP, ORIGIN, true);
        let large = |n: usize| PasskeyCert {
            key: PublicKey::Rs256 {
                n: vec![0xff; n],
                e: vec![1, 0, 1],
            },
            ..good.clone()
        };
        assert_eq!(large(1025).check(None), Err(CertError::Signature));
        assert_eq!(large(MAX_KEY).check(None), Err(CertError::Damaged));
    }

    #[test]
    fn without_user_verification_it_does_not_hold() {
        let signed = signed(&cert(), RP, ORIGIN, false);
        assert_eq!(signed.check(None), Err(CertError::NotVerified));
    }

    #[test]
    fn origins_that_fit_a_relying_party() {
        assert!(origin_fits("http://localhost:47913", "localhost"));
        assert!(origin_fits("https://a.example.com", "example.com"));
        assert!(!origin_fits("http://a.example.com", "example.com"));
        assert!(!origin_fits("http://127.0.0.1:47913", "localhost"));
        assert!(!origin_fits("https://badexample.com", "example.com"));
        assert!(!origin_fits("http://localhost:47913/x", "localhost"));
        assert!(!origin_fits("http://localhost:47913", ""));
    }
}
