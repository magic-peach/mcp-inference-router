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

[breaker]
failure_threshold = 2
open_ms = 30000
half_open_max_calls = 1
success_threshold = 1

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
    /// Server-to-client notifications seen so far, oldest first.
    notifications: Vec<Value>,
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
            if msg.get("id").is_none() {
                self.notifications.push(msg);
            }
        }
    }

    /// Waits for a notification with this method and `params.uri`.
    async fn wait_for_update(&mut self, uri: &str) -> Value {
        let matches = |n: &Value| {
            n["method"] == "notifications/resources/updated" && n["params"]["uri"] == uri
        };
        loop {
            if let Some(n) = self.notifications.iter().find(|n| matches(n)) {
                return n.clone();
            }
            let line = tokio::time::timeout(Duration::from_secs(10), self.lines.next_line())
                .await
                .expect("notification in time")
                .unwrap()
                .expect("server closed stdout");
            self.notifications
                .push(serde_json::from_str(&line).unwrap());
        }
    }

    async fn read(&mut self, uri: &str) -> Value {
        let r = self.call("resources/read", json!({ "uri": uri })).await;
        let text = r["result"]["contents"][0]["text"]
            .as_str()
            .unwrap_or_else(|| panic!("{uri}: {r}"));
        serde_json::from_str(text).unwrap()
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
        notifications: vec![],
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
    let caps = &init["result"]["capabilities"];
    assert!(caps["tools"].is_object(), "{init}");
    assert!(caps["prompts"].is_object(), "{init}");
    assert_eq!(caps["resources"]["subscribe"], json!(true), "{init}");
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

/// Arguments that make each tool do real work.
fn sample_args(tool: &str) -> Value {
    match tool {
        "route_completion" | "explain_route" => json!({"prompt": "ping", "tenant": "cand-1"}),
        "route_batch" => json!({"items": [{"prompt": "a"}, {"prompt": "b"}]}),
        _ => json!({}),
    }
}

#[tokio::test]
async fn every_tool_is_annotated_and_its_output_matches_its_schema() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = start(&dir).await;
    let tools = c.call("tools/list", json!({})).await["result"]["tools"].clone();
    for t in tools.as_array().unwrap() {
        let name = t["name"].as_str().unwrap();
        let ann = &t["annotations"];
        for hint in ["readOnlyHint", "idempotentHint", "openWorldHint"] {
            assert!(ann[hint].is_boolean(), "{name} has no {hint}: {t}");
        }
        let read_only = ann["readOnlyHint"] == json!(true);
        assert_eq!(
            read_only,
            name != "route_completion" && name != "route_batch",
            "{name}"
        );
        if !read_only {
            assert_eq!(ann["destructiveHint"], json!(false), "{name}");
        }

        let schema = t["outputSchema"].clone();
        assert!(schema.is_object(), "{name} has no outputSchema");
        let r = c.tool(name, sample_args(name)).await;
        assert_ne!(r["isError"], json!(true), "{name}: {r}");
        let out = &r["structuredContent"];
        let validator = jsonschema::validator_for(&schema).unwrap();
        let errors: Vec<String> = validator.iter_errors(out).map(|e| e.to_string()).collect();
        assert!(
            errors.is_empty(),
            "{name} output breaks its outputSchema: {errors:?}\n{out}"
        );

        // And the schema is not vacuous: dropping a required field breaks it.
        let required = schema["required"].as_array().cloned().unwrap_or_default();
        assert!(
            !required.is_empty(),
            "{name}: outputSchema requires nothing"
        );
        let mut broken = out.clone();
        broken
            .as_object_mut()
            .unwrap()
            .remove(required[0].as_str().unwrap());
        assert!(
            !validator.is_valid(&broken),
            "{name}: schema accepts {broken}"
        );
    }
}

#[tokio::test]
async fn resources_explain_past_decisions_and_report_state() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = start(&dir).await;

    let list = c.call("resources/list", json!({})).await;
    let mut uris: Vec<&str> = list["result"]["resources"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["uri"].as_str().unwrap())
        .collect();
    uris.sort();
    assert_eq!(
        uris,
        [
            "router://backends",
            "router://decisions/latest",
            "router://metrics"
        ]
    );
    let templates = c.call("resources/templates/list", json!({})).await;
    let mut tpl: Vec<&str> = templates["result"]["resourceTemplates"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["uriTemplate"].as_str().unwrap())
        .collect();
    tpl.sort();
    assert_eq!(
        tpl,
        [
            "router://decisions/{request_id}",
            "router://tenants/{tenant}"
        ]
    );

    // Nothing routed yet.
    let none = c
        .call(
            "resources/read",
            json!({"uri": "router://decisions/latest"}),
        )
        .await;
    assert!(none["error"].is_object(), "{none}");

    let r = c
        .tool(
            "route_completion",
            json!({"prompt": "ping", "tenant": "cand-7"}),
        )
        .await;
    let id = r["structuredContent"]["request_id"].as_u64().unwrap();

    let latest = c.read("router://decisions/latest").await;
    assert_eq!(latest["request_id"], json!(id));
    assert_eq!(latest["outcome"], "routed");
    assert_eq!(latest["backend"], "solid");
    // The whole story: ranked both, flaky failed twice, solid answered.
    assert_eq!(latest["ranked"].as_array().unwrap().len(), 2);
    let tried: Vec<(&str, bool)> = latest["attempts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| (a["backend"].as_str().unwrap(), a["ok"].as_bool().unwrap()))
        .collect();
    assert_eq!(tried, [("flaky", false), ("flaky", false), ("solid", true)]);
    assert_eq!(c.read(&format!("router://decisions/{id}")).await, latest);

    let backends = c.read("router://backends").await;
    assert_eq!(backends["backends"].as_array().unwrap().len(), 2);
    let tenant = c.read("router://tenants/cand-7").await;
    assert_eq!(tenant["requests"], json!(1));
    assert_eq!(c.read("router://metrics").await["failovers"], json!(1));

    for missing in [
        "router://decisions/999",
        "router://tenants/nobody",
        "router://nope",
    ] {
        let r = c.call("resources/read", json!({"uri": missing})).await;
        assert_eq!(r["error"]["code"], json!(-32002), "{missing}: {r}");
    }
}

#[tokio::test]
async fn subscribers_hear_when_a_breaker_changes_state() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = start(&dir).await;
    for uri in ["router://backends", "router://decisions/latest"] {
        let r = c.call("resources/subscribe", json!({"uri": uri})).await;
        assert!(r["result"].is_object(), "{r}");
    }
    let bad = c
        .call("resources/subscribe", json!({"uri": "router://tenants/x"}))
        .await;
    assert!(bad["error"].is_object(), "{bad}");

    // flaky fails twice (threshold 2), so its breaker opens mid-request.
    c.tool("route_completion", json!({"prompt": "ping"})).await;
    c.wait_for_update("router://backends").await;
    c.wait_for_update("router://decisions/latest").await;
    let flaky = c.read("router://backends").await["backends"]
        .as_array()
        .unwrap()
        .iter()
        .find(|b| b["name"] == "flaky")
        .cloned()
        .unwrap();
    assert_eq!(flaky["circuit_state"], "open");

    // After unsubscribing, no more updates for that URI.
    c.call(
        "resources/unsubscribe",
        json!({"uri": "router://decisions/latest"}),
    )
    .await;
    c.notifications.clear();
    c.tool("route_completion", json!({"prompt": "pong"})).await;
    c.call("ping", json!({})).await;
    assert!(
        !c.notifications
            .iter()
            .any(|n| n["params"]["uri"] == "router://decisions/latest"),
        "{:?}",
        c.notifications
    );
}

#[tokio::test]
async fn extract_job_fields_prompt_carries_the_job_schema() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = start(&dir).await;
    let list = c.call("prompts/list", json!({})).await;
    let p = &list["result"]["prompts"][0];
    assert_eq!(p["name"], "extract_job_fields");
    let args: Vec<(&str, bool)> = p["arguments"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| (a["name"].as_str().unwrap(), a["required"] == json!(true)))
        .collect();
    assert!(args.contains(&("posting_text", true)), "{p}");
    assert!(args.contains(&("source_url", false)), "{p}");

    let got = c
        .call(
            "prompts/get",
            json!({"name": "extract_job_fields", "arguments": {
                "posting_text": "SWE Intern, 6 months, PPO. Stipend ₹75,000/month; ₹1.5L/month on conversion. Gurugram.",
                "source_url": "https://example.com/jobs/42"
            }}),
        )
        .await;
    let result = &got["result"];
    let text = result["messages"][0]["content"]["text"].as_str().unwrap();
    assert!(text.contains("₹75,000/month"), "{text}");
    assert!(text.contains("https://example.com/jobs/42"));
    assert!(text.contains("route_completion"));
    let schema = &result["_meta"]["response_schema"];
    for field in [
        "stipend_inr_month",
        "post_conversion_inr_month",
        "work_mode",
        "locations",
    ] {
        assert!(schema["properties"][field].is_object(), "{field}: {schema}");
    }
    assert_eq!(
        schema["properties"]["work_mode"]["enum"],
        json!(["on_site", "remote", "hybrid"])
    );
}
