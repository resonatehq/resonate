//! The roster over the `members` table: discovery, the bucket split it
//! feeds, a node leaving, and the single-node shape. Needs
//! `TEST_POSTGRES_URL`, and empties the database it names.
//!
//! One test, not several: the rosters all heartbeat into the one `members`
//! table, so phases that expect a certain membership must not run at the
//! same time as another phase's.

use std::time::Duration;

use resonate_core::roster::ResonateRoster;
use resonate_server_postgres::{MembersRoster, PostgresEngine};
use resonate_sql::deadlines::owner;

/// A roster heartbeat fast enough to test against: a hundred times a second,
/// with a row going stale in under half a second.
fn roster(url: &str, name: &str) -> MembersRoster {
    MembersRoster::new(
        url.to_string(),
        name.to_string(),
        format!("test://{name}"),
        100,
        400,
    )
}

/// `n` ids of one kind, the shape the bucket split is asked about.
fn ids(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("promise:{i}")).collect()
}

async fn connect(url: &str) -> PostgresEngine {
    let engine = PostgresEngine::connect(url, 2, 30_000, 10, true)
        .await
        .expect("connect");
    engine.init(true).await.expect("schema");
    engine
}

#[tokio::test(flavor = "multi_thread")]
async fn roster_splits_deadlines_across_nodes() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("TEST_POSTGRES_URL not set: skipped");
        return;
    };
    // The engine's init is what creates the `members` table.
    connect(&url).await;
    // ─── Phase one: a single node ────────────────────────────────────────────

    let solo = roster(&url, "roster-test-solo");
    solo.init(false).await.expect("roster");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        solo.peers().is_empty(),
        "a lone node grew peers: {:?}",
        solo.peers()
    );
    // No peers, every bucket: the shape a single-node deployment takes, and
    // the reason its behaviour is unchanged.
    let solo_peers = solo.peers();
    for id in ids(20) {
        assert_eq!(owner(&id, solo.me(), &solo_peers), solo.me());
    }
    solo.stop().await.expect("stop solo");

    // ─── Phase two: three nodes ──────────────────────────────────────────────

    let a = roster(&url, "roster-test-a");
    let b = roster(&url, "roster-test-b");
    let c = roster(&url, "roster-test-c");
    a.init(false).await.expect("roster a");
    b.init(false).await.expect("roster b");
    c.init(false).await.expect("roster c");

    // Discovery: within a few heartbeats each node sees the other two — and
    // only them, a stale row from an earlier phase must not count as a peer.
    tokio::time::sleep(Duration::from_millis(600)).await;
    let expected = ["roster-test-a", "roster-test-b", "roster-test-c"];
    for (r, me) in [
        (&a, "roster-test-a"),
        (&b, "roster-test-b"),
        (&c, "roster-test-c"),
    ] {
        let mut peers = r.peers();
        peers.sort();
        let mut want: Vec<String> = expected
            .iter()
            .filter(|n| **n != me)
            .map(|n| n.to_string())
            .collect();
        want.sort();
        assert_eq!(peers, want, "node {me} sees the wrong membership");
    }

    // The steady state: each deadline's ownership is one node, and all three
    // views agree on which. Counting the owners of fifty ids over the three
    // nodes is the test the task names — every deadline fires once.
    let ids = ids(50);
    let views: Vec<(String, Vec<String>)> = [&a, &b, &c]
        .iter()
        .map(|r| (r.me().to_string(), r.peers()))
        .collect();
    for id in &ids {
        let owners: Vec<&str> = views
            .iter()
            .map(|(me, peers)| owner(id, me, peers))
            .collect();
        assert!(
            owners.iter().all(|o| *o == owners[0]),
            "views disagree on {id}: {owners:?}"
        );
        assert!(
            expected.contains(&owners[0]),
            "owner of {id} is not a member: {}",
            owners[0]
        );
    }
    // And the split is not degenerate: fifty ids across three nodes do not
    // all land on one.
    let counts: Vec<usize> = views
        .iter()
        .map(|(me, peers)| {
            ids.iter()
                .filter(|id| owner(id, me, peers) == me.as_str())
                .count()
        })
        .collect();
    assert_eq!(
        counts.iter().sum::<usize>(),
        ids.len(),
        "ownership is not a partition"
    );
    assert!(
        counts.iter().min().unwrap() > &0,
        "a node owns nothing: a={} b={} c={}",
        counts[0],
        counts[1],
        counts[2]
    );

    // A node leaves: its heartbeat goes stale, the survivors drop it from the
    // view, and its deadlines move — to owners the remaining views agree on.
    // In the running server this is what makes a dead node's deadlines fire
    // again: not its wheel, which stopped with it, but the survivors' wheels,
    // within a sweep_interval of the membership noticing.
    a.stop().await.expect("stop a");
    tokio::time::sleep(Duration::from_millis(900)).await;
    for r in [(&b, "roster-test-b"), (&c, "roster-test-c")] {
        assert!(
            !r.0.peers().iter().any(|p| p == "roster-test-a"),
            "{} still sees a after its heartbeat went stale: {:?}",
            r.1,
            r.0.peers()
        );
    }
    let survivors: Vec<(String, Vec<String>)> = [&b, &c]
        .iter()
        .map(|r| (r.me().to_string(), r.peers()))
        .collect();
    for id in &ids {
        let owners: Vec<&str> = survivors
            .iter()
            .map(|(me, peers)| owner(id, me, peers))
            .collect();
        assert!(
            owners.iter().all(|o| *o == owners[0]),
            "survivors disagree on who owns {id} now: {owners:?}"
        );
        assert_ne!(
            owners[0], "roster-test-a",
            "{id} still owned by the dead node"
        );
    }

    b.stop().await.expect("stop b");
    c.stop().await.expect("stop c");
}
