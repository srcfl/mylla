//! Mylla: a live, attributed shared folder for agents and people.
//!
//! This crate does the I/O. What to do is decided in `mylla-core`.

pub mod config;
pub mod fs;
pub mod identity;
pub mod index;
pub mod merge;
pub mod store;
pub mod sync;
