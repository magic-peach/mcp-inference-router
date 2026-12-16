//! Drives the real binary over stdio JSON-RPC, the way an MCP client does.

use std::process::Stdio;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};

const CONFIG: &str = r#"
[server]
db_path = "DB_PATH"
metrics_addr = ""

[[backends]]
name = "flaky"
kind = "mock"
model = "m1"
tier = "economy"
mock = { latency_ms = 1, failure_rate = 1.0 }

[[backends]]
name = "solid"
kind = "mock"
model = "m2"
tier = "standard"
input_usd_per_mtok = 1.0
output_usd_per_mtok = 1.0
mock = { latency_ms = 1 }
"#;

struct Client {
    _child: Child,
    stdin: ChildStdin,
    lines: Lines<BufReader<ChildStdout>>,
    next_id: u64,
}

impl Client {
    async fn send(&mut self, msg: Value) {
        let mut line = serde_json::to_vec(&msg).unwrap();
        line.push(b'\n');
        self.stdin.write_all(&line).await.unwrap();
        self.stdin.flush().await.unwrap();
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        self.next_id += 1;
        let id = self.next_id;
        self.send(json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .await;
        loop {
            let line = tokio::time::timeout(Duration::from_secs(10), self.lines.next_line())
                .await
                .expect("response in time")
                .unwrap()
                .expect("server closed stdout");
            let msg: Value = serde_json::from_str(&line).unwrap();
            if msg["id"] == json!(id) {
                return msg;
            }
        }
    }

    async fn tool(&mut self, name: &str, args: Value) -> Value {
        let resp = self
            .call("tools/call", json!({"name": name, "arguments": args}))
            .await;
        resp["result"].clone()
    }
}

async fn start(dir: &tempfile::TempDir) -> Client {
    let db = dir.path().join("e2e.db");
    let cfg_path = dir.path().join("router.toml");
    std::fs::write(&cfg_path, CONFIG.replace("DB_PATH", db.to_str().unwrap())).unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_mcp-inference-router"))
        .arg("--config")
        .arg(&cfg_path)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let stdin = child.stdin.take().unwrap();
    let lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut c = Client {
        _child: child,
        stdin,
        lines,
        next_id: 0,
    };

    let init = c
        .call(
            "initialize",
            json!({
                "protocolVersion": "2025-06-18",
                "capabilities": {},
                "clientInfo": {"name": "e2e-test", "version": "0"}
            }),
        )
        .await;
    assert!(
        init["result"]["capabilities"]["tools"].is_object(),
        "{init}"
    );
    c.send(json!({"jsonrpc": "2.0", "method": "notifications/initialized"}))
        .await;
    c
}

#[tokio::test]
async fn exposes_all_tools_and_routes_with_failover() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = start(&dir).await;

    let tools = c.call("tools/list", json!({})).await;
    let mut names: Vec<String> = tools["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["name"].as_str().unwrap().to_string())
        .collect();
    names.sort();
    assert_eq!(
        names,
        [
            "explain_route",
            "get_metrics",
            "list_backends",
            "route_batch",
            "route_completion",
            "tenant_usage"
        ]
    );

    let r = c
        .tool(
            "route_completion",
            json!({"prompt": "ping", "task_type": "chat"}),
        )
        .await;
    assert_ne!(r["isError"], json!(true), "{r}");
    let out = &r["structuredContent"];
    assert_eq!(out["backend"], "solid", "{r}");
    assert_eq!(out["failovers"], 1);
    assert!(out["response"].as_str().unwrap().contains("ping"));

    let b = c.tool("list_backends", json!({})).await;
    assert_eq!(
        b["structuredContent"]["backends"].as_array().unwrap().len(),
        2
    );

    let m = c.tool("get_metrics", json!({})).await;
    let m = &m["structuredContent"];
    assert_eq!(m["failovers"], 1);
    let flaky = m["backends"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["name"] == "flaky")
        .unwrap();
    assert_eq!(flaky["totals"]["errors"], 2);
}

#[tokio::test]
async fn impossible_constraints_return_a_tool_error() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = start(&dir).await;
    let r = c
        .tool(
            "route_completion",
            json!({"prompt": "x", "max_latency_ms": 0}),
        )
        .await;
    assert_eq!(r["isError"], json!(true), "{r}");
    let text = r["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("no backend satisfies"), "{text}");
}
