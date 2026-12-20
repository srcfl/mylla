//! The parts of Mylla that decide things: ids, paths, chunks, ops, members, the state of a folder,
//! how to merge, and the engine that says what to do next.
//!
//! Nothing here touches the network, the disk or the clock, so the daemon and the simulation run
//! the same code (decision D1 in `docs/PLAN.md`).

pub mod chunk;
pub mod engine;
pub mod files;
pub mod fork;
pub mod history;
pub mod id;
pub mod meet;
pub mod member;
pub mod merge;
pub mod op;
pub mod path;
mod project;
pub mod proto;
pub mod state;
