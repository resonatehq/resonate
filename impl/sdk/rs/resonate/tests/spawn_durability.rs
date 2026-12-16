//! Regression tests for `RunTask::spawn` settle durability and child-panic
//! propagation through `Context::flush_local_work`.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use resonate_sdk::error::Result;
use resonate_sdk::network::{LocalNetwork, Network};
use resonate_sdk::resonate::{Resonate, ResonateConfig};
use serde_json::{json, Value};

struct FaultSettleNetwork {
    inner: LocalNetwork,
    fail_fence_settle: bool,
    fulfilled_resolved: AtomicBool,
    released: AtomicBool,
}

impl FaultSettleNetwork {
    fn new(fail_fence_settle: bool) -> Self {
        Self {
            inner: LocalNetwork::new(Some("pid-1".to_string()), Some("default".to_string())),
            fail_fence_settle,
            fulfilled_resolved: AtomicBool::new(false),
            released: AtomicBool::new(false),
        }
    }
}

#[async_trait]
impl Network for FaultSettleNetwork {
    fn pid(&self) -> &str {
        self.inner.pid()
    }
    fn group(&self) -> &str {
        self.inner.group()
    }
    fn unicast(&self) -> &str {
        self.inner.unicast()
    }
    fn anycast(&self) -> &str {
        self.inner.anycast()
    }
    async fn start(&self) -> Result<()> {
        self.inner.start().await
    }
    async fn stop(&self) -> Result<()> {
        self.inner.stop().await
    }
    fn recv(&self, callback: Box<dyn Fn(String) + Send + Sync>) {
        self.inner.recv(callback);
    }
    fn target_resolver(&self, target: &str) -> String {
        self.inner.target_resolver(target)
    }

    async fn send(&self, req_str: String) -> Result<String> {
        let req: Value = serde_json::from_str(&req_str).unwrap();
        let kind = req["kind"].as_str().unwrap_or("");
        let corr_id = req["head"]["corrId"].as_str().unwrap_or("c").to_string();

        if self.fail_fence_settle
            && kind == "task.fence"
            && req["data"]["action"]["kind"].as_str() == Some("promise.settle")
        {
            return Ok(json!({
                "kind": kind,
                "head": { "corrId": corr_id, "status": 409, "version": "2026-04-01" },
                "data": "Version mismatch"
            })
            .to_string());
        }

        let out = self.inner.send(req_str).await?;
        if kind == "task.fulfill"
            && req["data"]["action"]["data"]["state"].as_str() == Some("resolved")
        {
            self.fulfilled_resolved.store(true, Ordering::SeqCst);
        }
        if kind == "task.release" {
            self.released.store(true, Ordering::SeqCst);
        }
        Ok(out)
    }
}

#[resonate_sdk::function]
async fn child_ok(x: i64) -> Result<i64> {
    Ok(x + 1)
}

#[resonate_sdk::function]
async fn child_panic(_x: i64) -> Result<i64> {
    panic!("child boom")
}

#[resonate_sdk::function]
async fn wf_spawn_await(ctx: &resonate_sdk::context::Context) -> Result<i64> {
    let h = ctx.run(child_ok, 41i64).spawn()?;
    h.await
}

#[resonate_sdk::function]
async fn wf_spawn_unawaited(ctx: &resonate_sdk::context::Context) -> Result<i64> {
    let _h = ctx.run(child_ok, 41i64).spawn()?;
    Ok(99)
}

#[resonate_sdk::function]
async fn wf_spawn_panic_unawaited(ctx: &resonate_sdk::context::Context) -> Result<i64> {
    let _h = ctx.run(child_panic, 1i64).spawn()?;
    Ok(99)
}

#[tokio::test]
async fn spawned_settle_failure_must_not_fulfill_awaited_parent() {
    let net = Arc::new(FaultSettleNetwork::new(true));
    let r = Resonate::new(ResonateConfig {
        network: Some(net.clone()),
        pid: Some("pid-1".to_string()),
        ttl: Some(60_000),
        ..Default::default()
    });
    r.register(wf_spawn_await).unwrap();
    let h = r.run("wf-await", wf_spawn_await, ()).spawn().await.unwrap();
    let _ = tokio::time::timeout(Duration::from_millis(150), h.result()).await;
    r.stop().await.unwrap();

    assert!(
        !net.fulfilled_resolved.load(Ordering::SeqCst),
        "parent task must not fulfill Resolved when spawned child promise.settle failed"
    );
}

#[tokio::test]
async fn spawned_settle_failure_must_not_fulfill_unawaited_parent() {
    let net = Arc::new(FaultSettleNetwork::new(true));
    let r = Resonate::new(ResonateConfig {
        network: Some(net.clone()),
        pid: Some("pid-1".to_string()),
        ttl: Some(60_000),
        ..Default::default()
    });
    r.register(wf_spawn_unawaited).unwrap();
    let h = r
        .run("wf-unawaited", wf_spawn_unawaited, ())
        .spawn()
        .await
        .unwrap();
    let _ = tokio::time::timeout(Duration::from_millis(150), h.result()).await;
    r.stop().await.unwrap();

    assert!(
        !net.fulfilled_resolved.load(Ordering::SeqCst),
        "parent task must not fulfill Resolved when fire-and-forget child promise.settle failed"
    );
    assert!(
        net.released.load(Ordering::SeqCst),
        "parent task should be released for retry when child settle failed"
    );
}

#[tokio::test]
async fn spawned_child_panic_must_fail_flush_and_release_parent() {
    let net = Arc::new(FaultSettleNetwork::new(false));
    let r = Resonate::new(ResonateConfig {
        network: Some(net.clone()),
        pid: Some("pid-1".to_string()),
        ttl: Some(60_000),
        ..Default::default()
    });
    r.register(wf_spawn_panic_unawaited).unwrap();
    let h = r
        .run("wf-panic", wf_spawn_panic_unawaited, ())
        .spawn()
        .await
        .unwrap();
    let _ = tokio::time::timeout(Duration::from_millis(150), h.result()).await;
    r.stop().await.unwrap();

    assert!(
        !net.fulfilled_resolved.load(Ordering::SeqCst),
        "parent task must not fulfill Resolved when spawned child panicked"
    );
    assert!(
        net.released.load(Ordering::SeqCst),
        "parent task should be released for retry when spawned child panicked"
    );
}
