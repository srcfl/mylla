//! The parts of Mylla that decide things: ids, paths, chunks and, later, ops, state and merging.
//!
//! Nothing here touches the network, the disk or the clock, so the daemon and the simulation run
//! the same code (decision D1 in `docs/PLAN.md`).

pub mod chunk;
pub mod id;
pub mod path;
