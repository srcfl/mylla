//! Mylla: a live, attributed shared folder for agents and people.
//!
//! This crate does the I/O. What to do is decided in `mylla-core`.

pub mod api;
pub mod cli;
pub mod config;
pub mod daemon;
pub mod fs;
pub mod git;
pub mod identity;
pub mod index;
pub mod invite;
mod merge;
pub mod myllra;
pub mod pair;
pub mod removal;
pub mod secret;
pub mod send;
pub mod store;
pub mod sync;
pub mod text;
pub mod ticket;
pub mod time;
pub mod ui;

/// TLS for the Myllra API uses the same crypto as iroh: `ring`, with the post-quantum hybrid key
/// exchange X25519MLKEM768 first, as Myllra prefers. So no other crypto library is built. It is
/// chosen once for the process.
pub fn install_crypto() {
    let provider = std::sync::Arc::unwrap_or_clone(iroh::tls::default_provider());
    let _ = provider.install_default();
}
