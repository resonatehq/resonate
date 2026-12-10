//! The roster port: who else is serving alongside this process.
//!
//! A roster is a *view* of the membership, and the contract is deliberately
//! weak: a wrong view may cost duplicated work or a later fire, never wrong
//! state. Nothing is ever forwarded on it — a consumer asks it who is alive
//! and decides on its own what to do with the answer. (For deadline
//! bucketing that decision is rendezvous hashing; for a shared-storage
//! deployment the routing decision is always "handle it here", the kafka
//! branch's `Route::Any`, because any node can reach the same state.)

use async_trait::async_trait;

use super::Unavailable;

/// A Resonate roster: this node's name, and the peers it believes are live.
///
/// Implementations own their own liveness — a heartbeat table, a gossip
/// protocol, whatever the deployment has. What the port promises is only that
/// [`peers`](ResonateRoster::peers) answers from a snapshot the implementation
/// keeps fresh, so a caller may read it on a hot path without I/O.
#[async_trait]
pub trait ResonateRoster: Send + Sync {
    /// Acquire resources and start the background work membership needs.
    ///
    /// Same shape, and for the same reason, as every other port's: opening a
    /// connection can fail, so failing to join the membership is a startup
    /// error and not a request answered wrongly later. `debug` is the
    /// process-wide debug flag; under it the clock belongs to the caller, so
    /// an implementation must not start work that runs on wall time.
    async fn init(&self, debug: bool) -> Result<(), Unavailable> {
        let _ = debug;
        Ok(())
    }

    /// Stop the background work and release resources.
    ///
    /// Called once, like every port's. Safe to call when `init` was never.
    async fn stop(&self) -> Result<(), Unavailable> {
        Ok(())
    }

    /// This node's name, as its peers know it.
    ///
    /// Stable for the life of the process and, across restarts, stable enough
    /// that the other members agree on it — the name is what a consumer hashes
    /// against, so two nodes reporting one name stand in one bucket together,
    /// which the contract prices as duplicated work, not wrong state.
    fn me(&self) -> &str;

    /// The other members this node believes are live, its own name excluded.
    ///
    /// A snapshot, not a promise: a member missed here costs a later fire,
    /// a member listed wrongly costs duplicated work — see the contract
    /// above. An empty list is the single-node answer, and a consumer that
    /// sees it does everything itself.
    fn peers(&self) -> Vec<String>;
}
