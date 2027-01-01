//! Tracing against a collector on the loopback interface.

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::process::Output;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{Sandbox, describe, wait_until};
use serde_json::Value;

const TRACE: &str = "0af7651916cd43dd8448eb211c80319c";
const PARENT: &str = "b7ad6b7169203331";

#[derive(Default)]
struct Request {
    path: String,
    headers: String,
    body: Value,
}

/// An OTLP collector that records what it receives.
struct Collector {
    url: String,
    requests: Arc<Mutex<Vec<Request>>>,
}

impl Collector {
    fn start() -> Self {
        Self::answering_after(Duration::ZERO)
    }

    fn answering_after(delay: Duration) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let requests: Arc<Mutex<Vec<Request>>> = Arc::default();
        let received = requests.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let mut reader = BufReader::new(stream.unwrap());
                let mut request = Request::default();
                reader.read_line(&mut request.path).unwrap();
                let mut length = 0;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) <= 2 {
                        break;
                    }
                    let line = line.to_ascii_lowercase();
                    if let Some(value) = line.strip_prefix("content-length:") {
                        length = value.trim().parse().unwrap();
                    }
                    request.headers += &line;
                }
                let mut body = vec![0; length];
                if reader.read_exact(&mut body).is_err() {
                    continue;
                }
                request.body = if request
                    .headers
                    .contains("content-type: application/x-protobuf")
                {
                    decode(Message::Request, &body)
                } else {
                    serde_json::from_slice(&body).unwrap_or_default()
                };
                received.lock().unwrap().push(request);
                std::thread::sleep(delay);
                let _ = reader.get_mut().write_all(
                    b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n",
                );
            }
        });
        Self { url, requests }
    }

    fn spans(&self) -> Vec<Value> {
        let requests = self.requests.lock().unwrap();
        requests
            .iter()
            .flat_map(|r| {
                r.body["resourceSpans"][0]["scopeSpans"][0]["spans"]
                    .as_array()
                    .unwrap()
                    .clone()
            })
            .collect()
    }
}

/// The protobuf messages of an export.
#[derive(Clone, Copy)]
enum Message {
    Request,
    ResourceSpans,
    Resource,
    ScopeSpans,
    Scope,
    Span,
    Status,
    KeyValue,
    AnyValue,
}

fn varint(bytes: &mut &[u8]) -> u64 {
    let mut value = 0;
    for shift in (0..).step_by(7) {
        let (&byte, rest) = bytes.split_first().unwrap();
        *bytes = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte < 0x80 {
            break;
        }
    }
    value
}

/// Reads protobuf into the shape of the JSON encoding.
fn decode(message: Message, mut bytes: &[u8]) -> Value {
    use Message as M;

    let mut object = serde_json::Map::new();
    while !bytes.is_empty() {
        let tag = varint(&mut bytes);
        let (number, data) = match tag & 7 {
            0 => (varint(&mut bytes), &[][..]),
            1 => {
                let (value, rest) = bytes.split_at(8);
                bytes = rest;
                (u64::from_le_bytes(value.try_into().unwrap()), &[][..])
            }
            2 => {
                let length = varint(&mut bytes) as usize;
                let (value, rest) = bytes.split_at(length);
                bytes = rest;
                (0, value)
            }
            other => panic!("wire type {other}"),
        };
        let text = || Value::from(std::str::from_utf8(data).unwrap());
        let hex = || Value::from(data.iter().map(|b| format!("{b:02x}")).collect::<String>());
        let (key, value, repeated) = match (message, tag >> 3, tag & 7) {
            (M::Request, 1, 2) => ("resourceSpans", decode(M::ResourceSpans, data), true),
            (M::ResourceSpans, 1, 2) => ("resource", decode(M::Resource, data), false),
            (M::ResourceSpans, 2, 2) => ("scopeSpans", decode(M::ScopeSpans, data), true),
            (M::Resource, 1, 2) => ("attributes", decode(M::KeyValue, data), true),
            (M::ScopeSpans, 1, 2) => ("scope", decode(M::Scope, data), false),
            (M::ScopeSpans, 2, 2) => ("spans", decode(M::Span, data), true),
            (M::Scope, 1, 2) => ("name", text(), false),
            (M::Scope, 2, 2) => ("version", text(), false),
            (M::Span, 1, 2) => ("traceId", hex(), false),
            (M::Span, 2, 2) => ("spanId", hex(), false),
            (M::Span, 4, 2) => ("parentSpanId", hex(), false),
            (M::Span, 5, 2) => ("name", text(), false),
            (M::Span, 6, 0) => ("kind", number.into(), false),
            (M::Span, 7, 1) => ("startTimeUnixNano", number.to_string().into(), false),
            (M::Span, 8, 1) => ("endTimeUnixNano", number.to_string().into(), false),
            (M::Span, 9, 2) => ("attributes", decode(M::KeyValue, data), true),
            (M::Span, 15, 2) => ("status", decode(M::Status, data), false),
            (M::Status, 2, 2) => ("message", text(), false),
            (M::Status, 3, 0) => ("code", number.into(), false),
            (M::KeyValue, 1, 2) => ("key", text(), false),
            (M::KeyValue, 2, 2) => ("value", decode(M::AnyValue, data), false),
            (M::AnyValue, 1, 2) => ("stringValue", text(), false),
            (M::AnyValue, 3, 0) => ("intValue", (number as i64).to_string().into(), false),
            (_, field, wire) => panic!("unexpected field {field} of wire type {wire}"),
        };
        if repeated {
            let list = object
                .entry(key)
                .or_insert_with(|| Value::Array(Vec::new()));
            list.as_array_mut().unwrap().push(value);
        } else {
            object.insert(key.into(), value);
        }
    }
    Value::Object(object)
}

fn traced(sandbox: &Sandbox, env: &[(&str, &str)], args: &[&str]) -> Output {
    sandbox
        .command(env!("CARGO_BIN_EXE_rd"))
        .envs(env.iter().copied())
        .arg("--db")
        .arg(sandbox.file("rd.db"))
        .args(args)
        .output()
        .unwrap()
}

fn attribute<'a>(span: &'a Value, key: &str) -> Option<&'a str> {
    let value = &span["attributes"]
        .as_array()?
        .iter()
        .find(|a| a["key"] == key)?["value"];
    value["stringValue"]
        .as_str()
        .or_else(|| value["intValue"].as_str())
}

fn named<'a>(spans: &'a [Value], name: &str) -> Vec<&'a Value> {
    spans.iter().filter(|s| s["name"] == name).collect()
}

const FLOW: &str = r#"
name: flow
params:
  who: me
steps:
  - id: before
    run: echo "$TRACEPARENT $TRACESTATE" > before.env
  - id: gate
    depends: [before]
    wait: true
  - id: fix
    depends: [gate]
    loop:
      max: 1
      steps:
        - id: after
          run: echo "$TRACEPARENT" > after.env
"#;

#[test]
fn a_run_is_one_trace_across_wait_and_respond() {
    let sandbox = Sandbox::new();
    sandbox.write("flow.yaml", FLOW);
    let collector = Collector::start();
    let traceparent = format!("00-{TRACE}-{PARENT}-01");
    let env = [
        ("OTEL_EXPORTER_OTLP_ENDPOINT", collector.url.as_str()),
        ("OTEL_EXPORTER_OTLP_HEADERS", "x-token=a%20b"),
        ("OTEL_SERVICE_NAME", "tested"),
    ];
    let mut first = env.to_vec();
    first.extend([
        ("TRACEPARENT", traceparent.as_str()),
        ("TRACESTATE", "vendor=1"),
    ]);

    let started = traced(
        &sandbox,
        &first,
        &["start", "flow.yaml", "--run-id", "r", "--tag", "ticket=T-1"],
    );
    assert!(started.status.success(), "{}", describe(&started));
    assert_eq!(
        collector.spans().len(),
        1,
        "the root span waits for the end"
    );
    // The responder's own context must not split the trace.
    let responded = traced(&sandbox, &env, &["respond", "r"]);
    assert!(responded.status.success(), "{}", describe(&responded));

    let spans = collector.spans();
    assert_eq!(spans.len(), 5, "{spans:?}");
    assert!(spans.iter().all(|s| s["traceId"] == TRACE), "{spans:?}");
    let root = named(&spans, "flow")[0];
    assert_eq!(root["parentSpanId"], PARENT);
    assert_eq!(attribute(root, "rd.run_id"), Some("r"));
    assert_eq!(attribute(root, "rd.workflow"), Some("flow"));
    assert_eq!(attribute(root, "rd.status"), Some("succeeded"));
    assert_eq!(attribute(root, "rd.tag.ticket"), Some("T-1"));
    assert_eq!(attribute(root, "rd.param.who"), Some("me"));
    for name in ["before", "gate", "fix", "after"] {
        let step = named(&spans, name);
        assert_eq!(step.len(), 1, "{name}");
        assert_eq!(step[0]["parentSpanId"], root["spanId"]);
        assert_eq!(attribute(step[0], "rd.status"), Some("succeeded"));
        assert_eq!(attribute(step[0], "rd.attempt"), Some("1"));
    }
    let after = named(&spans, "after")[0];
    assert_eq!(attribute(after, "rd.loop_id"), Some("fix"));
    assert_eq!(attribute(after, "rd.iteration"), Some("1"));
    assert_eq!(attribute(after, "rd.exit_code"), Some("0"));
    for (file, name, state) in [
        ("before.env", "before", " vendor=1"),
        ("after.env", "after", ""),
    ] {
        let span = named(&spans, name)[0]["spanId"].as_str().unwrap();
        assert_eq!(
            sandbox.read(file).trim_end(),
            format!("00-{TRACE}-{span}-01{state}")
        );
    }

    let requests = collector.requests.lock().unwrap();
    assert!(requests[0].path.starts_with("POST /v1/traces "));
    assert!(requests[0].headers.contains("x-token: a b"));
    assert!(
        requests[0]
            .headers
            .contains("content-type: application/x-protobuf")
    );
    assert_eq!(
        requests[0].body["resourceSpans"][0]["resource"]["attributes"][0]["value"]["stringValue"],
        "tested"
    );
}

#[test]
fn retry_and_stop_stay_in_the_trace() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "flow.yaml",
        "name: flow\nsteps:\n  - id: check\n    run: test -f ok\n  - id: gate\n    depends: [check]\n    wait: true\n",
    );
    let collector = Collector::start();
    let endpoint = format!("{}/custom", collector.url);
    let env = [("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT", endpoint.as_str())];

    traced(&sandbox, &env, &["start", "flow.yaml", "--run-id", "r"]);
    sandbox.write("ok", "");
    traced(&sandbox, &env, &["retry", "r"]);
    let stopped = traced(&sandbox, &env, &["stop", "r"]);
    assert!(stopped.status.success(), "{}", describe(&stopped));

    let spans = collector.spans();
    let roots = named(&spans, "flow");
    assert_eq!(roots.len(), 2);
    assert_ne!(roots[0]["spanId"], roots[1]["spanId"]);
    assert_eq!(attribute(roots[1], "rd.status"), Some("aborted"));
    assert_eq!(named(&spans, "check").len(), 2);
    assert_eq!(
        attribute(named(&spans, "gate")[0], "rd.status"),
        Some("aborted")
    );
    let trace = &spans[0]["traceId"];
    assert!(spans.iter().all(|s| &s["traceId"] == trace));
    assert!(
        collector.requests.lock().unwrap()[0]
            .path
            .starts_with("POST /custom ")
    );
}

#[test]
fn runs_in_different_databases_sharing_a_trace_have_distinct_spans() {
    let collector = Collector::start();
    let traceparent = format!("00-{TRACE}-{PARENT}-01");
    let env = [
        ("OTEL_EXPORTER_OTLP_ENDPOINT", collector.url.as_str()),
        ("TRACEPARENT", traceparent.as_str()),
    ];
    for _ in 0..2 {
        let sandbox = Sandbox::new();
        sandbox.write("flow.yaml", "name: flow\nsteps: [{id: a, run: 'true'}]\n");
        let result = traced(&sandbox, &env, &["start", "flow.yaml"]);
        assert!(result.status.success(), "{}", describe(&result));
    }

    let spans = collector.spans();
    let steps = named(&spans, "a");
    assert_eq!(steps.len(), 2);
    assert_ne!(steps[0]["spanId"], steps[1]["spanId"]);
}

#[test]
fn the_protocol_is_chosen_by_the_environment() {
    const GENERAL: &str = "OTEL_EXPORTER_OTLP_PROTOCOL";
    const TRACES: &str = "OTEL_EXPORTER_OTLP_TRACES_PROTOCOL";
    for (protocols, content_type) in [
        (&[(GENERAL, "http/json")][..], "application/json"),
        (&[(TRACES, "http/json")], "application/json"),
        (
            &[(GENERAL, "http/protobuf"), (TRACES, "http/json")],
            "application/json",
        ),
        (
            &[(GENERAL, "http/json"), (TRACES, "http/protobuf")],
            "application/x-protobuf",
        ),
    ] {
        let sandbox = Sandbox::new();
        sandbox.write("flow.yaml", "name: flow\nsteps: [{id: a, run: 'true'}]\n");
        let collector = Collector::start();
        let mut env = vec![("OTEL_EXPORTER_OTLP_ENDPOINT", collector.url.as_str())];
        env.extend(protocols);

        let result = traced(&sandbox, &env, &["start", "flow.yaml"]);

        assert!(result.status.success(), "{}", describe(&result));
        let spans = collector.spans();
        let root = named(&spans, "flow")[0];
        assert_eq!(named(&spans, "a")[0]["parentSpanId"], root["spanId"]);
        let header = format!("content-type: {content_type}\r\n");
        let requests = collector.requests.lock().unwrap();
        assert!(
            requests.iter().all(|r| r.headers.contains(&header)),
            "{protocols:?}"
        );
    }
}

#[test]
fn an_unknown_protocol_only_warns() {
    let sandbox = Sandbox::new();
    sandbox.write("flow.yaml", "steps: [{id: a, run: 'true'}]\n");
    let collector = Collector::start();
    let env = [
        ("OTEL_EXPORTER_OTLP_ENDPOINT", collector.url.as_str()),
        ("OTEL_EXPORTER_OTLP_PROTOCOL", "grpc"),
    ];

    let result = traced(&sandbox, &env, &["start", "flow.yaml"]);

    assert!(result.status.success(), "{}", describe(&result));
    let warning = String::from_utf8_lossy(&result.stderr);
    assert!(
        warning.contains("unsupported OTLP protocol `grpc`"),
        "{warning}"
    );
    assert!(collector.requests.lock().unwrap().is_empty());
}

#[test]
fn nothing_is_traced_without_an_endpoint() {
    let sandbox = Sandbox::new();
    sandbox.write("flow.yaml", FLOW);

    sandbox.json(&["start", "flow.yaml", "--run-id", "r"]);

    assert_eq!(sandbox.read("before.env"), " \n");
}

#[test]
fn a_broken_collector_never_fails_a_run() {
    let sandbox = Sandbox::new();
    sandbox.write(
        "flow.yaml",
        "steps: [{id: a, run: 'true'}, {id: b, run: 'true'}, {id: c, run: 'true'}]\n",
    );
    // Accepts connections into its backlog but never answers.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = silent.local_addr().unwrap();
    let started = std::time::Instant::now();
    for (run_id, endpoint) in [
        ("silent", format!("http://{address}")),
        ("tls", format!("https://{address}")),
        ("refused", "http://127.0.0.1:1".into()),
        ("malformed", "not a url".into()),
    ] {
        let env = [("OTEL_EXPORTER_OTLP_ENDPOINT", endpoint.as_str())];
        let result = traced(&sandbox, &env, &["start", "flow.yaml", "--run-id", run_id]);
        assert!(result.status.success(), "{}", describe(&result));
        let warning = String::from_utf8_lossy(&result.stderr);
        assert!(warning.contains("cannot export traces"), "{warning}");
    }
    // At most two timeouts per process, however many steps there are.
    assert!(started.elapsed() < std::time::Duration::from_secs(14));
}

/// A collector that answers, but slowly, must not use up the time that `on_exit`
/// has once a run is stopped.
#[test]
fn a_slow_collector_does_not_cut_cleanup_short() {
    let sandbox = Sandbox::new();
    let cleanup: String = (1..=4)
        .map(|i| format!("  - id: clean{i}\n    run: sleep 0.1; echo {i} >> $RD_RUN_ID.cleaned\n"))
        .collect();
    for (file, step) in [
        ("running.yaml", "run: touch started; sleep 60"),
        ("waiting.yaml", "wait: true"),
    ] {
        sandbox.write(
            file,
            &format!("name: flow\nsteps:\n  - id: main\n    {step}\non_exit:\n{cleanup}"),
        );
    }
    let collector = Collector::answering_after(Duration::from_millis(1500));
    let env = [("OTEL_EXPORTER_OTLP_ENDPOINT", collector.url.as_str())];

    // Stopped by its own runner, then by `rd stop` itself.
    for (run_id, file, detach) in [
        ("running", "running.yaml", &["--detach"][..]),
        ("waiting", "waiting.yaml", &[]),
    ] {
        let mut args = vec!["start", file, "--run-id", run_id];
        args.extend(detach);
        let started = traced(&sandbox, &env, &args);
        assert!(started.status.success(), "{}", describe(&started));
        if run_id == "running" {
            wait_until("the step to start", || sandbox.file("started").exists());
        }
        let before = collector.spans().len();

        let stopped = traced(&sandbox, &env, &["stop", run_id]);

        assert!(stopped.status.success(), "{}", describe(&stopped));
        assert_eq!(sandbox.read(&format!("{run_id}.cleaned")), "1\n2\n3\n4\n");
        let status = sandbox.status(run_id);
        assert_eq!(status["status"], "aborted");
        assert_eq!(status["error"], "stopped");
        // `main`, four cleanup steps and the root, all in the last export.
        wait_until("the spans", || collector.spans().len() == before + 6);
    }
}
