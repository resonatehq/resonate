//! The in-memory timer, and what it takes to point it at the engine.
//!
//! [`Engine`] reports every deadline a transition arms, and the durable
//! row it wrote is the truth. This is the cache in front of that: a wheel of
//! the near future, so a deadline fires when it comes due rather than whenever
//! the sweep next runs.
//!
//! Nothing here is load-bearing for correctness. The wheel holds a bounded
//! prefix of the deadlines one process has heard about, which is not the same
//! set as the deadlines that exist — another instance's arming is invisible
//! until the next backfill, a restart empties it, and a full wheel drops its
//! farthest entries. Every one of those gaps is closed by the sweep the server
//! still runs. What the timer buys is latency, and it buys it by being wrong in
//! only one direction: it may fire late or not at all, never early on something
//! that is not due.

use std::sync::{Arc, Weak};

use crate::engine::{Scheduled, Timeout};
use resonate_core::util;
use resonate_timer_wheel::timer::{BoxFuture, Clock, OnBackfill, OnFire, TimerConfig};
use resonate_timer_wheel::{Comparator, Timer};

use crate::server::Server;

// ─── Bucketing ───────────────────────────────────────────────────────────────

/// Which member of the roster owns the deadline keyed on `id`.
///
/// Rendezvous hashing: every member scores itself against the id, and the
/// highest score wins. Every member computing this from the same membership
/// agrees on the winner, and removing one member moves only its own share —
/// no ring, no buckets to repartition. The score is a hash of member then id,
/// so the assignment is a uniform shuffle of the id space rather than a
/// prefix split.
///
/// The id is hashed alone — not the deadline's kind — because a promise row
/// and its task row are two deadlines on one id, and sending them to the same
/// node halves the row that node's transactions touch.
///
/// With no peers every deadline is mine, which is the single-node answer and
/// today's behaviour. The contract upstream of this function is weak: two
/// members who disagree about the membership may both win one id, which costs
/// a duplicated fire that row locks already resolve, and a member missing
/// from the view costs its deadlines a wait for the sweep. Nothing here can
/// write wrong state.
pub fn owner<'a>(id: &str, me: &'a str, peers: &'a [String]) -> &'a str {
    let mut best = me;
    let mut best_score = score(me, id);
    for peer in peers {
        let s = score(peer, id);
        if s > best_score {
            best = peer;
            best_score = s;
        }
    }
    best
}

/// The score of one member for the deadline keyed on `id`.
///
/// Written out rather than borrowed: the whole point of the score is that
/// every member computes the same winner, and std's `DefaultHasher` makes no
/// promise its algorithm keeps across Rust releases. A rolling deploy that
/// mixed builds would then disagree about owners — duplicated fires on one
/// side, deadlines waiting for the sweep on the other, for as long as the
/// mix lasted. These eleven constants are fixed forever, which buys
/// agreement that does not depend on the build.
///
/// The hash itself is FNV-1a over the member, a `0xFF` separator (a byte no
/// UTF-8 string contains, so `"a"`+`"bc"` and `"ab"`+`"c"` cannot collide),
/// and the id — then splitmix64's finalizer. The finalizer is not optional:
/// FNV-1a alone leaves sequential ids (`promise:1`, `promise:2`, …, the
/// shape a deployment actually produces) visibly lopsided across members,
/// and one member of three holding no bucket is exactly the imbalance the
/// bucketing exists to prevent.
fn score(member: &str, id: &str) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = FNV_OFFSET;
    for byte in member
        .bytes()
        .chain(std::iter::once(0xff))
        .chain(id.bytes())
    {
        hash ^= byte as u64;
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    // splitmix64 finalizer.
    hash = (hash ^ (hash >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    hash = (hash ^ (hash >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    hash ^ (hash >> 31)
}

/// The timer as this server instantiates it.
pub type DeadlineTimer = Timer<Timeout, TimeoutComparator>;

/// Identity for the wheel: two deadlines are the same one when they are the
/// same kind on the same row.
///
/// The id alone will not do. One promise row carries a promise deadline and a
/// task deadline at the same time, and a task's retry and lease deadlines are
/// two states of one id — merging either pair would silently drop a deadline
/// the engine armed.
///
/// A lease's `pid` is deliberately not part of this. The same lease renewed by
/// the same holder is the same deadline moving, which is exactly the case the
/// wheel's replace-don't-duplicate behaviour exists for.
pub struct TimeoutComparator;

impl Comparator<Timeout> for TimeoutComparator {
    fn eq(&self, a: &Timeout, b: &Timeout) -> bool {
        a.kind() == b.kind() && a.id() == b.id()
    }
}

/// Milliseconds since the epoch, the same clock the engine is driven with.
pub fn clock() -> Clock {
    Arc::new(|| util::system_time_ms().max(0) as u64)
}

/// Build the timer for `server`.
///
/// The handle is weak because the server owns the timer: the fire callback
/// pointing back at it would otherwise be a cycle that never drops. A failed
/// upgrade means the server is gone, and a deadline with no server to fire it
/// against is nothing to do.
pub fn build(capacity: usize, wheel_refresh: u64, server: Weak<Server>) -> DeadlineTimer {
    let refresh = std::time::Duration::from_millis(wheel_refresh);
    let cfg = TimerConfig {
        capacity,
        // Half full is when to look for more. Paired with `backfill_interval`
        // it is a floor on how often the world is re-read, not a promise to
        // fill the wheel: a deployment with fewer deadlines than capacity sits
        // permanently below the mark and refills on the interval alone.
        low_watermark: capacity / 2,
        backfill_interval: refresh,
        // The same interval as the backstop. This bounds how long a deadline
        // another instance armed can stay invisible here.
        idle: refresh,
    };

    let fire_handle = server.clone();
    let on_fire: OnFire<Timeout> = Arc::new(move |batch| {
        let server = fire_handle.clone();
        Box::pin(async move {
            let Some(server) = server.upgrade() else {
                return;
            };
            server
                .fire(batch.into_iter().map(|t| t.value).collect())
                .await;
        }) as BoxFuture<()>
    });

    let fill_handle = server;
    let on_backfill: OnBackfill<Timeout> = Arc::new(move |_now, room| {
        let server = fill_handle.clone();
        Box::pin(async move {
            let Some(server) = server.upgrade() else {
                return Vec::new();
            };
            let Ok(engine) = server.engine() else {
                return Vec::new();
            };
            match engine.upcoming(room).await {
                // Only the deadlines this node owns enter the wheel. The
                // others belong to peers, whose wheels hold them; a deadline
                // nobody arms is what the sweep is for.
                Ok(rows) => server
                    .mine(rows)
                    .into_iter()
                    .map(scheduled_to_entry)
                    .collect(),
                Err(e) => {
                    tracing::warn!(error = %e, "Timer backfill failed; the sweep still covers it");
                    Vec::new()
                }
            }
        }) as BoxFuture<Vec<resonate_timer_wheel::Timeout<Timeout>>>
    });

    Timer::new(cfg, TimeoutComparator, clock(), on_fire, on_backfill)
}

/// A deadline the engine reported, in the form the wheel stores.
///
/// A negative instant cannot happen — every deadline is an epoch millisecond —
/// but the wheel's deadline is unsigned, so the clamp says what to do rather
/// than leaving it to a wrapping cast. Zero is "already due", which is the
/// right reading of a deadline before the epoch.
pub fn scheduled_to_entry(s: Scheduled) -> resonate_timer_wheel::Timeout<Timeout> {
    resonate_timer_wheel::Timeout::new(s.at.max(0) as u64, s.timeout)
}

#[cfg(test)]
mod bucket_tests {
    use super::owner;

    fn members() -> Vec<String> {
        ["a".to_string(), "b".to_string(), "c".to_string()].into()
    }

    #[test]
    fn a_member_with_no_peers_owns_every_deadline() {
        for id in ["p:1", "p:2", "task:9", "schedule:nightly"] {
            assert_eq!(owner(id, "a", &[]), "a");
        }
    }

    #[test]
    fn every_deadline_has_exactly_one_owner() {
        let peers = members();
        // A hundred ids across the four kinds a deployment actually holds.
        let ids: Vec<String> = (0..25)
            .flat_map(|i| {
                [
                    format!("promise:{i}"),
                    format!("task:{i}"),
                    format!("schedule:{i}"),
                    format!("timer:{i}"),
                ]
            })
            .collect();
        for m in ["a", "b", "c"] {
            for id in &ids {
                // Every view names some member of the roster — never
                // anything else, and never nothing.
                assert!(
                    ["a", "b", "c"].contains(&owner(id, m, &peers)),
                    "owner of {id} seen from {m} is not a member"
                );
            }
        }
    }

    #[test]
    fn every_view_agrees_on_the_owner() {
        let peers = members();
        for i in 0..50 {
            let id = &format!("p:{i}");
            let seen: Vec<&str> = ["a", "b", "c"]
                .iter()
                .map(|m| owner(id, m, &peers))
                .collect();
            assert!(
                seen.iter().all(|o| *o == seen[0]),
                "views disagree on {id}: {seen:?}"
            );
        }
    }

    #[test]
    fn a_deadline_moves_when_its_owner_leaves() {
        let three = members();
        let two = vec!["b".to_string(), "c".to_string()];
        // Whatever `a` owned when it was present is not owned by `a` once it
        // is gone — the whole point of the membership view.
        for i in 0..50 {
            let id = &format!("p:{i}");
            if owner(id, "a", &three) == "a" {
                assert_eq!(owner(id, "b", &two), owner(id, "c", &two));
                assert_ne!(owner(id, "b", &two), "a");
            }
        }
    }

    #[test]
    fn a_deadline_stays_put_when_an_unrelated_member_leaves() {
        // The property rendezvous is chosen for: removing one member moves
        // only its own share, so a membership change does not reshuffle the
        // deadlines a node that stayed is holding in its wheel.
        let two = vec!["a".to_string(), "b".to_string()];
        for i in 0..50 {
            let id = &format!("p:{i}");
            if owner(id, "a", &members()) == "a" {
                assert_eq!(owner(id, "a", &two), "a");
            }
        }
    }
}
