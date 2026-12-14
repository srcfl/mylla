//! Ids. Every hash is BLAKE3.

use std::fmt;

use serde::{Deserialize, Serialize};

macro_rules! id {
    ($(#[$doc:meta])* $name:ident($inner:ty)) => {
        $(#[$doc])*
        #[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        pub struct $name(pub $inner);

        impl AsRef<[u8]> for $name {
            fn as_ref(&self) -> &[u8] {
                self.0.as_ref()
            }
        }

        /// Lowercase hex.
        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.as_ref().iter().try_for_each(|byte| write!(f, "{byte:02x}"))
            }
        }

        impl fmt::Debug for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}({self})", stringify!($name))
            }
        }
    };
}

id! {
    /// A BLAKE3 hash.
    Hash([u8; 32])
}
id! {
    /// An Ed25519 public key. The same bytes are the device's iroh endpoint id.
    DeviceId([u8; 32])
}
id! {
    /// The hash of the folder's genesis record.
    FolderId(Hash)
}
id! {
    /// The hash of a signed op.
    OpId(Hash)
}
id! {
    /// The hash of a version: path, content, parents and, unless it is a merge, the op.
    VersionId(Hash)
}

impl Hash {
    /// The plain BLAKE3 hash of `data`, the same as `b3sum` and the id iroh-blobs uses.
    ///
    /// For content only. Ids of records use a derived key each, so that no file can pass for one.
    pub fn of(data: &[u8]) -> Self {
        Self(blake3::hash(data).into())
    }

    /// The id of a record. `context` names the kind of record and the version of its format.
    pub(crate) fn of_record(context: &str, record: &[u8]) -> Self {
        Self(blake3::derive_key(context, record))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_is_plain_blake3_in_hex() {
        // The first test vector of the BLAKE3 reference implementation: no input.
        let hex = "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262";
        assert_eq!(Hash::of(b"").to_string(), hex);
        assert_eq!(format!("{:?}", OpId(Hash::of(b""))), format!("OpId({hex})"));
    }
}
