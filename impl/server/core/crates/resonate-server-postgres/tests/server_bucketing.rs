//! Three real servers — the shared SQL [`Server`], each with its own timer,
//! sweep and roster — on one PostgreSQL database. In the steady state every
//! deadline's firing transaction runs on exactly one node, which is counted
//! where the task says to count it: [`Engine::process`] calls with
//! [`Input::Internal`], one per deadline fired. A node that dies has its
//! deadlines fired by a survivor instead. Needs `TEST_POSTGRES_URL`, and
//! empties the database it names.
//!
//! One test, for the same reason `roster.rs` is: the nodes share the one
//! database, so the phases must not run against each other.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use resonate_core::router::ResonateRouter;
use resonate_core::types::{Message, RequestEnvelope, RequestHead, SUPPORTED_VERSIONS};
use resonate_core::{ResonateServer, Unavailable};
use resonate_server_postgres::{MembersRoster, PostgresEngine};
use resonate_sql::deadlines::owner;
use resonate_sql::engine::{Engine, Input, Outgoing, Output, Scheduled};
use resonate_sql::StorageResult;
use serde_json::json;

const T0: i64 = 1_700_000_000_000;
const NAMES: [&str; 3] = ["bucket-a", "bucket-b", "bucket-c"];
/// How often each wheel re-reads the durable deadlines, and the longest it
/// sleeps: short, so a deadline fires well within the wait below.
const WHEEL_REFRESH_MS: u64 = 200;
/// The backstop, left far in the future: the test must see the timer's
/// behaviour, and a sweep inside the window would fire everything everywhere.
const SWEEP_INTERVAL_MS: u64 = 60_000;
/// How long from `now` to the deadlines under test.
const TIMEOUT_MS: i64 = 1_000;
/// Long enough for the deadline to pass and the wheel to fire it, short
/// enough that the sweep — a minute away — never gets there first.
const SETTLE_MS: u64 = 2_200;

/// A no-op router: the promises under test are timers, whose firing emits
/// nothing, so no message is ever routed. The server needs the handle to
/// exist, and that is all it needs here.
struct DropRouter;

#[async_trait]
impl ResonateRouter for DropRouter {
    async fn route(&self, _address: &str, _msg: &Message) -> Result<(), Unavailable> {
        Ok(())
    }
}

/// A real engine, counting what the server asked of itself.
///
/// Every [`Input::Internal`] is one deadline fire — the narrow, idempotent
/// form the timer uses — and that is the count the task names. External
/// requests and the sweep's `tick` are not fires and are not counted.
struct CountingEngine {
    inner: PostgresEngine,
    fires: Arc<AtomicUsize>,
}

#[async_trait]
impl Engine for CountingEngine {
    async fn process(&self, input: Input<'_>, now: i64) -> Output {
        if matches!(input, Input::Internal(_)) {
            self.fires.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.process(input, now).await
    }

    async fn tick(&self, now: i64) -> StorageResult<(usize, Vec<Outgoing>, Vec<Scheduled>)> {
        self.inner.tick(now).await
    }

    async fn upcoming(&self, limit: usize) -> StorageResult<Vec<Scheduled>> {
        self.inner.upcoming(limit).await
    }

    fn returns_messages(&self) -> bool {
        true
    }
}

/// A roster heartbeat fast enough to test against, as in `roster.rs`.
fn roster(url: &str, name: &str) -> MembersRoster {
    MembersRoster::new(
        url.to_string(),
        name.to_string(),
        format!("test://{name}"),
        100,
        400,
    )
}

fn req(kind: &str, data: serde_json::Value) -> RequestEnvelope {
    RequestEnvelope {
        kind: kind.to_string(),
        head: RequestHead {
            corr_id: "t".to_string(),
            version: SUPPORTED_VERSIONS[0].to_string(),
            auth: None,
            debug_time: None,
        },
        data,
    }
}

/// One node: a real server over a counting engine and its own membership.
async fn node(url: &str, name: &str) -> (Arc<dyn ResonateServer>, Arc<AtomicUsize>) {
    let engine = PostgresEngine::connect(url, 2, 30_000, 10, false)
        .await
        .expect("connect");
    engine.init(true).await.expect("schema");
    let fires = Arc::new(AtomicUsize::new(0));
    let counting = CountingEngine {
        inner: engine,
        fires: Arc::clone(&fires),
    };
    let url = url.to_string();
    let name = name.to_string();
    let connect = move |_debug: bool| {
        let counting = counting;
        Box::pin(async move { Ok(Arc::new(counting) as Arc<dyn Engine>) })
            as std::pin::Pin<
                Box<dyn std::future::Future<Output = Result<Arc<dyn Engine>, Unavailable>> + Send>,
            >
    };
    let server = resonate_sql::server::Server::new(
        Box::new(connect),
        Arc::new(DropRouter),
        Some(Arc::new(roster(&url, &name))),
        resonate_sql::server::Options {
            server_url: String::new(),
            wheel_capacity: 8192,
            wheel_refresh: WHEEL_REFRESH_MS,
            sweep_interval: SWEEP_INTERVAL_MS,
        },
    );
    server.init(false).await.expect("server init");
    (server, fires)
}

/// A timer promise due `TIMEOUT_MS` from `now`; timers are external, so the
/// deadline lands in `upcoming`, and firing one emits nothing.
async fn create_timer(e: &PostgresEngine, id: &str, now: i64) {
    let r = req(
        "promise.create",
        json!({
            "id": id,
            "timeoutAt": now + TIMEOUT_MS,
            "param": {},
            "tags": { "resonate:timer": "true" }
        }),
    );
    let out = e.process(Input::External(&r), now).await;
    assert_eq!(out.response.expect("a response").head.status, 200);
}

/// How many of `ids` each member of `membership` owns, computed the same way
/// the servers compute it. `roster.rs` proves the live views converge to
/// this; here it is the split written down.
fn expected(ids: &[String], membership: &[&str]) -> Vec<usize> {
    let peers: Vec<String> = membership.iter().skip(1).map(|n| n.to_string()).collect();
    let mut counts = vec![0usize; membership.len()];
    for id in ids {
        for (i, me) in membership.iter().enumerate() {
            if owner(id, me, &peers) == *me {
                counts[i] += 1;
                break;
            }
        }
    }
    counts
}

#[tokio::test(flavor = "multi_thread")]
async fn three_servers_fire_each_deadline_once() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        eprintln!("TEST_POSTGRES_URL not set: skipped");
        return;
    };

    // The schema, then a clean table: the deadlines counted below must be
    // this test's and nobody else's.
    let bootstrap = PostgresEngine::connect(&url, 2, 30_000, 10, true)
        .await
        .expect("connect");
    bootstrap.init(true).await.expect("schema");
    let reset = req("debug.reset", json!({}));
    let out = bootstrap.process(Input::External(&reset), T0).await;
    assert_eq!(out.response.expect("a response").head.status, 200);
    drop(bootstrap);

    // Three servers up, membership discovered before any deadline exists.
    let mut servers = Vec::new();
    let mut fires = Vec::new();
    let creator = PostgresEngine::connect(&url, 2, 30_000, 10, false)
        .await
        .expect("connect");
    for name in NAMES {
        let (server, count) = node(&url, name).await;
        servers.push(server);
        fires.push(count);
    }
    tokio::time::sleep(Duration::from_millis(600)).await;

    // ─── Phase one: the steady state ────────────────────────────────────────

    // Thirty timer promises, created through one engine — the deadlines are
    // shared database state, so creation is not what distributes them.
    let now = resonate_core::util::system_time_ms();
    let ids: Vec<String> = (0..30).map(|i| format!("bucket-fire-{i}")).collect();
    for id in &ids {
        create_timer(&creator, id, now).await;
    }

    // Past the deadline, past several refreshes, far from the sweep: what is
    // going to fire has fired.
    tokio::time::sleep(Duration::from_millis(SETTLE_MS)).await;

    // Each deadline fired once: the sum of the three nodes' fires is the
    // number of deadlines, so nothing fired twice and nothing is missing.
    let total: usize = fires.iter().map(|f| f.load(Ordering::Relaxed)).sum();
    assert_eq!(total, ids.len(), "fires across all nodes != deadlines");

    // And the split is the bucket split: each node fired exactly the ids its
    // view owns, no more, no fewer.
    let got: Vec<usize> = fires.iter().map(|f| f.load(Ordering::Relaxed)).collect();
    assert_eq!(
        got,
        expected(&ids, &NAMES),
        "nodes must fire their own bucket"
    );

    // ─── Phase two: a node dies ─────────────────────────────────────────────

    // Stop one node for good. Its deadlines must not wait for it: the
    // survivors drop it from the view, its bucket joins theirs, and the
    // deadlines it owned fire on whoever owns them now.
    servers[2].stop().await.expect("stop c");
    for f in &fires {
        f.store(0, Ordering::Relaxed);
    }
    tokio::time::sleep(Duration::from_millis(900)).await; // past the TTL

    let now = resonate_core::util::system_time_ms();
    let late: Vec<String> = (0..20).map(|i| format!("bucket-late-{i}")).collect();
    for id in &late {
        create_timer(&creator, id, now).await;
    }
    tokio::time::sleep(Duration::from_millis(SETTLE_MS)).await;

    // All twenty fired on the two live nodes — including the ones the dead
    // node used to own — and the split is the two-node bucket split.
    let live = &NAMES[..2];
    let got: Vec<usize> = fires[..2]
        .iter()
        .map(|f| f.load(Ordering::Relaxed))
        .collect();
    assert_eq!(
        got.iter().sum::<usize>(),
        late.len(),
        "survivors did not fire everything"
    );
    assert_eq!(
        got,
        expected(&late, live),
        "survivors must fire their own bucket"
    );
    assert_eq!(
        fires[2].load(Ordering::Relaxed),
        0,
        "the stopped node fired again"
    );

    for server in &servers[..2] {
        server.stop().await.expect("stop survivor");
    }
}
