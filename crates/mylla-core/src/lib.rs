//! The parts of Mylla that decide things: ids, paths, chunks, ops, members and the state of a
//! folder. Merging and the engine come later.
//!
//! Nothing here touches the network, the disk or the clock, so the daemon and the simulation run
//! the same code (decision D1 in `docs/PLAN.md`).

pub mod chunk;
pub mod id;
pub mod member;
pub mod op;
pub mod path;
mod project;
pub mod state;
