//! Zero-knowledge AES-256-GCM encryption for capability file shares (`mylla send`).
//!
//! The 256-bit key lives only in the URL `#fragment` and is never sent to any HTTP server or proxy.
//! Nonces are deterministically derived from `(share_id, label)` via BLAKE3 keyed derivation, and
//! `share_id:label` is bound as AAD so blobs cannot be swapped across shares or labels.
//!
//! Uses AES-256-GCM because it is hardware-accelerated both in `ring` on the Rust daemon and in
//! `crypto.subtle` (WebCrypto) in every browser.

use data_encoding::{BASE64URL_NOPAD, HEXLOWER};
use rand::random;
use ring::aead::{AES_256_GCM, Aad, LessSafeKey, Nonce, UnboundKey};
use serde::{Deserialize, Serialize};

/// Nonce derivation domain string; must match `crates/mylla-wasm/src/lib.rs`.
pub const NONCE_CONTEXT: &str = "mylla send v1 nonce";
/// Current encrypted manifest version.
pub const MANIFEST_VERSION: u8 = 1;

/// Metadata encrypted inside `/s/<id>/manifest` so proxies and hosts do not even see the file name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub v: u8,
    pub name: String,
    pub size: u64,
    pub tree: String,
    pub root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
    pub created_ms: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_ms: Option<i64>,
}

#[derive(Debug, thiserror::Error)]
pub enum CryptoError {
    #[error("invalid share key")]
    BadKey,
    #[error("decryption failed (wrong key or tampered data)")]
    Decrypt,
    #[error("encryption failed")]
    Encrypt,
}

pub fn random_share_id() -> String {
    let bytes: [u8; 16] = random();
    HEXLOWER.encode(&bytes)
}

pub fn random_key() -> [u8; 32] {
    random()
}

pub fn encode_key(key: &[u8; 32]) -> String {
    BASE64URL_NOPAD.encode(key)
}

pub fn decode_key(text: &str) -> Result<[u8; 32], CryptoError> {
    let raw = BASE64URL_NOPAD
        .decode(text.trim().as_bytes())
        .map_err(|_| CryptoError::BadKey)?;
    raw.try_into().map_err(|_| CryptoError::BadKey)
}

/// Derives the 12-byte GCM nonce and AAD input `"{share_id}:{label}"`.
pub fn aad_bytes(share_id: &str, label: &str) -> Vec<u8> {
    let mut out = Vec::with_capacity(share_id.len() + 1 + label.len());
    out.extend_from_slice(share_id.as_bytes());
    out.push(b':');
    out.extend_from_slice(label.as_bytes());
    out
}

pub fn nonce_for(share_id: &str, label: &str) -> [u8; 12] {
    let input = aad_bytes(share_id, label);
    let derived = blake3::derive_key(NONCE_CONTEXT, &input);
    let mut nonce = [0u8; 12];
    nonce.copy_from_slice(&derived[..12]);
    nonce
}

/// Encrypts `plaintext` with AES-256-GCM (returns `ciphertext || 16-byte tag`).
pub fn seal(
    key: &[u8; 32],
    share_id: &str,
    label: &str,
    plaintext: &[u8],
) -> Result<Vec<u8>, CryptoError> {
    let unbound = UnboundKey::new(&AES_256_GCM, key).map_err(|_| CryptoError::Encrypt)?;
    let aead = LessSafeKey::new(unbound);
    let aad_buf = aad_bytes(share_id, label);
    let nonce = Nonce::assume_unique_for_key(nonce_for(share_id, label));
    let mut in_out = plaintext.to_vec();
    aead.seal_in_place_append_tag(nonce, Aad::from(&aad_buf), &mut in_out)
        .map_err(|_| CryptoError::Encrypt)?;
    Ok(in_out)
}

/// Decrypts `ciphertext || 16-byte tag` with AES-256-GCM.
pub fn open(
    key: &[u8; 32],
    share_id: &str,
    label: &str,
    ciphertext: &[u8],
) -> Result<Vec<u8>, CryptoError> {
    let unbound = UnboundKey::new(&AES_256_GCM, key).map_err(|_| CryptoError::Decrypt)?;
    let aead = LessSafeKey::new(unbound);
    let aad_buf = aad_bytes(share_id, label);
    let nonce = Nonce::assume_unique_for_key(nonce_for(share_id, label));
    let mut in_out = ciphertext.to_vec();
    let plain = aead
        .open_in_place(nonce, Aad::from(&aad_buf), &mut in_out)
        .map_err(|_| CryptoError::Decrypt)?;
    let len = plain.len();
    in_out.truncate(len);
    Ok(in_out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_and_tamper_detection() {
        let key = random_key();
        let id = random_share_id();
        let ct = seal(&key, &id, "manifest", b"hello world").unwrap();
        assert_eq!(open(&key, &id, "manifest", &ct).unwrap(), b"hello world");

        // Wrong label fails AAD/nonce check.
        assert!(open(&key, &id, "other", &ct).is_err());

        // Flipped bit fails authentication tag.
        let mut bad = ct.clone();
        bad[0] ^= 1;
        assert!(open(&key, &id, "manifest", &bad).is_err());

        // Wrong key fails.
        let other = random_key();
        assert!(open(&other, &id, "manifest", &ct).is_err());

        // Key encoding roundtrip.
        assert_eq!(decode_key(&encode_key(&key)).unwrap(), key);
    }
}
