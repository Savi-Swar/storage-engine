//! Deterministic simulation of whole nodes in one process: the shipped
//! server, engine and client code on a virtual clock and network, with one
//! seed deciding everything (`docs/simulation.md`).

pub mod cluster;
pub mod engine;
pub mod world;

pub use world::{NetConfig, NodeKey, Rng, Stats, World, WorldConfig};
