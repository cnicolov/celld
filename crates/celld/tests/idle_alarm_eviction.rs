//! A cell held resident for an imminent alarm must not stall idle eviction of
//! the other cold cells on the node.
// This subprocess fixture is outside the Actor execution boundary: its files
// and wall-clock waits belong to the test runner, not injected node storage.
#![allow(clippy::disallowed_methods)]
use std::fs;
use std::net::TcpListener;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use serde_json::{json, Value};

const WORKER: &str = r#"
import { DurableObject } from 'cloudflare:workers';
export class Proof extends DurableObject {
  async fetch(request) {
    const url = new URL(request.url);
    if (url.pathname === '/arm')
      await this.ctx.storage.setAlarm(Date.now() + 10 * 60 * 1000);
    else if (url.pathname === '/arm-later')
      await this.ctx.storage.setAlarm(Date.now() + 78 * 24 * 60 * 60 * 1000);
    else if (url.pathname !== '/read')
      this.ctx.storage.sql.exec('CREATE TABLE IF NOT EXISTS t (v)');
    return Response.json({ alarm: await this.ctx.storage.getAlarm() });
  }
  async alarm() {}
}
export default {fetch(request, env) {
  return env.PROOF.getByName(new URL(request.url).searchParams.get('cell')).fetch(request);
}};
"#;

struct Node {
    child: Child,
    _directory: tempfile::TempDir,
    log: PathBuf,
    origin: String,
    internal: String,
    client: reqwest::Client,
}

impl Node {
    async fn start() -> Self {
        let directory = tempfile::tempdir().unwrap();
        fs::write(directory.path().join("worker.js"), WORKER).unwrap();
        fs::write(
            directory.path().join("wrangler.json"),
            json!({
                "name": "idle-alarm-probe",
                "main": "worker.js",
                "no_bundle": true,
                "compatibility_date": "2026-01-01",
                "durable_objects": {"bindings": [{"name": "PROOF", "class_name": "Proof"}]},
                "migrations": [{"tag": "v1", "new_sqlite_classes": ["Proof"]}]
            })
            .to_string(),
        )
        .unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let log = directory.path().join("node.log");
        let output = fs::File::create(&log).unwrap();
        let child = Command::new(env!("CARGO_BIN_EXE_celld"))
            .args([
                "dev",
                directory.path().to_str().unwrap(),
                "--port",
                &port.to_string(),
                "--no-watch",
                "--logs",
            ])
            .env("CELLD_IDLE_EVICT_S", "1")
            // The production default: an alarm within the hour holds its cell.
            .env("CELLD_ALARM_RESIDENT_MS", "3600000")
            .env("CELLD_V8_HEAP_LIMIT_MB", "64")
            .env("NO_COLOR", "1")
            .stdout(Stdio::from(output.try_clone().unwrap()))
            .stderr(Stdio::from(output))
            .spawn()
            .unwrap();
        let mut node = Self {
            child,
            _directory: directory,
            log,
            origin: format!("http://localhost:{port}"),
            internal: String::new(),
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(3))
                .build()
                .unwrap(),
        };
        for _ in 0..300 {
            let text = fs::read_to_string(&node.log).unwrap();
            if let Some(address) = text.lines().find_map(|line| {
                line.split_once("celld internal listening on ")
                    .and_then(|(_, address)| address.split_whitespace().next())
            }) {
                node.internal = format!("http://{address}");
                if node
                    .client
                    .get(format!("{}/.well-known/celld/health", node.origin))
                    .send()
                    .await
                    .is_ok_and(|response| response.status().is_success())
                {
                    return node;
                }
            }
            assert!(node.child.try_wait().unwrap().is_none(), "{text}");
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!(
            "node did not start: {}",
            fs::read_to_string(&node.log).unwrap()
        );
    }

    async fn touch(&self, path: &str, cell: &str) -> Value {
        self.client
            .get(format!("{}{path}?cell={cell}", self.origin))
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .await
            .unwrap()
    }

    async fn wait_until_empty(&self, when: &str) {
        let mut last = Vec::new();
        for _ in 0..200 {
            last = self.residents().await;
            if last.is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!(
            "an idle cell stayed resident {when}: {last:?}\n{}",
            fs::read_to_string(&self.log).unwrap()
        );
    }

    async fn residents(&self) -> Vec<String> {
        let state: Value = self
            .client
            .get(format!("{}/state", self.internal))
            .send()
            .await
            .unwrap()
            .json()
            .await
            .unwrap();
        find(&state, "residents")
            .and_then(Value::as_array)
            .unwrap_or_else(|| panic!("no residents in /state: {state}"))
            .iter()
            .map(|cell| cell.as_str().unwrap().to_string())
            .collect()
    }
}

fn find<'a>(value: &'a Value, key: &str) -> Option<&'a Value> {
    match value {
        Value::Object(map) => map
            .get(key)
            .or_else(|| map.values().find_map(|value| find(value, key))),
        Value::Array(items) => items.iter().find_map(|value| find(value, key)),
        _ => None,
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        #[cfg(unix)]
        unsafe {
            libc::kill(self.child.id() as libc::pid_t, libc::SIGINT);
        }
        for _ in 0..100 {
            if self.child.try_wait().unwrap().is_some() {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_imminent_alarm_does_not_hold_other_idle_cells_resident() {
    let node = Node::start().await;
    // Touched first, so it is the least recently used candidate in the shared
    // isolate: the one idle eviction prefers.
    let armed = node.touch("/arm", "armed").await;
    assert!(armed["alarm"].is_number(), "alarm was not armed: {armed}");
    let held = node.residents().await;
    assert_eq!(held.len(), 1, "{held:?}");
    let held = held[0].clone();
    for cell in ["cold-0", "cold-1", "cold-2", "cold-3"] {
        node.touch("/", cell).await;
    }
    let resident = node.residents().await;
    assert_eq!(
        resident.len(),
        5,
        "cold cells never became resident: {resident:?}"
    );
    let mut last = Vec::new();
    for _ in 0..200 {
        last = node.residents().await;
        if last.iter().all(|id| *id == held) {
            // The imminent alarm still holds its own cell: the window is
            // worth a wake on an idle node, so this change must not evict it.
            assert_eq!(last, vec![held], "the imminent-alarm cell was evicted");
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!(
        "idle cells stayed resident behind an imminent alarm ({held}): {last:?}\n{}",
        fs::read_to_string(&node.log).unwrap()
    );
}

/// A finished workflow keeps one alarm, months out, to expire its evidence.
/// Any later read restores the cell at a new epoch, whose wake entry is
/// written after the read has finished. Nothing else ever runs on the cell, so
/// the core must learn from that write itself that the alarm is covered.
/// Staging held 100 such cells resident until the next restart (2026-12-26).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_restored_cell_with_a_distant_alarm_is_evicted_when_idle_again() {
    let node = Node::start().await;
    let armed = node.touch("/arm-later", "finished").await;
    assert!(armed["alarm"].is_number(), "alarm was not armed: {armed}");
    node.wait_until_empty("after it was armed").await;

    let read = node.touch("/read", "finished").await;
    assert_eq!(read["alarm"], armed["alarm"], "the restore lost the alarm");
    node.wait_until_empty("after one read restored it").await;
}
