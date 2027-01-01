//! Best-effort OpenTelemetry tracing over OTLP/HTTP, as protobuf or JSON.
//!
//! A run keeps one trace context in the database, so every process that works on
//! it adds to the same trace. Step spans are built from `step_runs` rows once they
//! have finished; rows that could not be exported are tried again later.

use std::cell::Cell;
use std::io::Read;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::db::{self, Db, RunRecord, StepRun};

/// Bounds how long an unreachable collector can hold up a run.
const TIMEOUT: Duration = Duration::from_secs(2);
const SAMPLED: u8 = 1;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Protocol {
    HttpProtobuf,
    HttpJson,
}

impl Protocol {
    fn parse(value: Option<&str>) -> Result<Self> {
        match value {
            None | Some("http/protobuf") => Ok(Self::HttpProtobuf),
            Some("http/json") => Ok(Self::HttpJson),
            Some(other) => bail!("unsupported OTLP protocol `{other}`"),
        }
    }

    fn content_type(self) -> &'static str {
        match self {
            Self::HttpProtobuf => "application/x-protobuf",
            Self::HttpJson => "application/json",
        }
    }
}

struct Config {
    protocol: Protocol,
    endpoint: String,
    headers: Vec<(String, String)>,
    service: String,
}

impl Config {
    /// `None` unless an OTLP endpoint is set and the protocol is supported.
    fn from_env() -> Option<Self> {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
        let endpoint = var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").or_else(|| {
            var("OTEL_EXPORTER_OTLP_ENDPOINT")
                .map(|base| format!("{}/v1/traces", base.trim_end_matches('/')))
        })?;
        let protocol = var("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL")
            .or_else(|| var("OTEL_EXPORTER_OTLP_PROTOCOL"));
        let protocol = Protocol::parse(protocol.as_deref())
            .inspect_err(|e| eprintln!("warning: cannot export traces: {e}"))
            .ok()?;
        Some(Self {
            protocol,
            endpoint,
            headers: var("OTEL_EXPORTER_OTLP_HEADERS")
                .map(|h| parse_headers(&h))
                .unwrap_or_default(),
            service: var("OTEL_SERVICE_NAME").unwrap_or_else(|| "rustdag".into()),
        })
    }
}

/// `k1=v1,k2=v2` with percent-encoded values.
fn parse_headers(list: &str) -> Vec<(String, String)> {
    list.split(',')
        .filter_map(|pair| pair.split_once('='))
        .map(|(k, v)| (k.trim().to_string(), percent_decode(v.trim())))
        .collect()
}

fn percent_decode(text: &str) -> String {
    let mut bytes = Vec::with_capacity(text.len());
    let mut rest = text.as_bytes();
    while let Some((&first, tail)) = rest.split_first() {
        let escaped = (first == b'%')
            .then(|| tail.get(..2))
            .flatten()
            .filter(|h| h.iter().all(u8::is_ascii_hexdigit))
            .and_then(|h| u8::from_str_radix(std::str::from_utf8(h).ok()?, 16).ok());
        match escaped {
            Some(byte) => {
                bytes.push(byte);
                rest = &tail[2..];
            }
            None => {
                bytes.push(first);
                rest = tail;
            }
        }
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

/// The trace a run belongs to, as stored with it.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Context {
    trace_id: String,
    /// Of the run's root span.
    span_id: String,
    parent_span_id: Option<String>,
    flags: u8,
    tracestate: Option<String>,
    /// Random per run, so that runs sharing a trace get distinct step span IDs.
    /// Unlike the root span ID, a retry keeps it. Empty if stored without one.
    #[serde(default)]
    namespace: String,
}

impl Context {
    /// Continues the caller's `TRACEPARENT`, or starts a new trace.
    fn create() -> Result<Self> {
        let incoming = std::env::var("TRACEPARENT")
            .ok()
            .and_then(|v| parse_traceparent(&v));
        let span_id = random_hex::<8>()?;
        let namespace = random_hex::<8>()?;
        Ok(match incoming {
            Some((trace_id, parent, flags)) => Self {
                trace_id,
                span_id,
                parent_span_id: Some(parent),
                flags,
                tracestate: std::env::var("TRACESTATE").ok().filter(|v| !v.is_empty()),
                namespace,
            },
            None => Self {
                trace_id: random_hex::<16>()?,
                span_id,
                parent_span_id: None,
                flags: SAMPLED,
                tracestate: None,
                namespace,
            },
        })
    }

    /// Derived from the row, so it is known before the step's span is exported.
    fn step_span_id(&self, row: i64) -> String {
        let seed = u64::from_str_radix(&self.namespace, 16).unwrap_or_default();
        // SplitMix64.
        let mut x = seed.wrapping_add((row as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15));
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        format!("{:016x}", (x ^ (x >> 31)).max(1))
    }
}

/// The trace ID, parent span ID and flags of a W3C `traceparent`.
fn parse_traceparent(value: &str) -> Option<(String, String, u8)> {
    let hex = |s: &str, len: usize| {
        s.len() == len && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    };
    let nonzero = |s: &str| s.bytes().any(|b| b != b'0');
    let mut parts = value.trim().split('-');
    let (version, trace, span, flags) =
        (parts.next()?, parts.next()?, parts.next()?, parts.next()?);
    let valid = hex(version, 2)
        && version != "ff"
        && (version != "00" || parts.next().is_none())
        && hex(trace, 32)
        && nonzero(trace)
        && hex(span, 16)
        && nonzero(span)
        && hex(flags, 2);
    valid.then_some((
        trace.to_string(),
        span.to_string(),
        u8::from_str_radix(flags, 16).ok()?,
    ))
}

fn random_hex<const N: usize>() -> Result<String> {
    let mut bytes = [0; N];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

/// Gives a retried run a new root span within its trace, as the previous one has
/// already been exported.
pub fn new_root_span(db: &Db, run_id: &str) -> Result<()> {
    let Some(stored) = db.trace_context(run_id)? else {
        return Ok(());
    };
    let mut context: Context = serde_json::from_str(&stored)?;
    context.span_id = random_hex::<8>()?;
    db.set_trace_context(run_id, &serde_json::to_string(&context)?)
}

/// Exports the spans of one run. No method fails the run.
pub struct Tracer {
    config: Config,
    context: Context,
    run_id: String,
    /// Set by a failed export; only the last one of the process is then tried.
    failed: Cell<bool>,
}

impl Tracer {
    /// `None` when tracing is not configured, or when the run has no trace
    /// context and `create` is not set.
    pub fn for_run(db: &Db, run_id: &str, create: bool) -> Option<Self> {
        let config = Config::from_env()?;
        let load = || -> Result<Option<Context>> {
            let stored = match db.trace_context(run_id)? {
                Some(stored) => stored,
                None if create => {
                    let context = serde_json::to_string(&Context::create()?)?;
                    db.set_trace_context(run_id, &context)?;
                    context
                }
                None => return Ok(None),
            };
            let mut context: Context = serde_json::from_str(&stored)?;
            if context.namespace.is_empty() {
                context.namespace = random_hex::<8>()?;
                db.set_trace_context(run_id, &serde_json::to_string(&context)?)?;
            }
            Ok(Some(context))
        };
        match load() {
            Ok(context) => Some(Self {
                config,
                context: context?,
                run_id: run_id.to_string(),
                failed: Cell::new(false),
            }),
            Err(e) => {
                eprintln!("warning: cannot trace run `{run_id}`: {e:#}");
                None
            }
        }
    }

    /// Makes the step's subprocess a child of the step's span.
    pub fn inject(&self, cmd: &mut Command, row: i64) {
        let span = self.context.step_span_id(row);
        let Context {
            trace_id, flags, ..
        } = &self.context;
        cmd.env("TRACEPARENT", format!("00-{trace_id}-{span}-{flags:02x}"));
        match &self.context.tracestate {
            Some(state) => cmd.env("TRACESTATE", state),
            None => cmd.env_remove("TRACESTATE"),
        };
    }

    /// Exports the steps that have finished.
    pub fn steps_finished(&self, db: &Db) {
        if !self.failed.get() {
            self.export(db, None);
        }
    }

    /// Exports the remaining steps and, unless the run only paused, its root span.
    pub fn run_stopped(&self, db: &Db, run: &RunRecord) {
        let ended = run.status != db::WAITING && run.status != db::RUNNING;
        self.export(db, ended.then_some(run));
    }

    fn export(&self, db: &Db, run: Option<&RunRecord>) {
        // The caller of the run chose not to sample this trace.
        if self.context.flags & SAMPLED == 0 {
            return;
        }
        let result = || -> Result<()> {
            let steps = db.untraced_step_runs(&self.run_id)?;
            let mut spans: Vec<Span> = steps.iter().map(|s| self.step_span(s)).collect();
            if let Some(run) = run {
                spans.push(self.run_span(run)?);
            }
            if spans.is_empty() {
                return Ok(());
            }
            self.send(spans)?;
            db.mark_traced(&steps.iter().map(|s| s.id).collect::<Vec<_>>())
        };
        if let Err(e) = result() {
            self.failed.set(true);
            eprintln!("warning: cannot export traces: {e:#}");
        }
    }

    fn step_span(&self, step: &StepRun) -> Span {
        let mut attributes = vec![
            string("rd.step_id", &step.step_id),
            string("rd.status", &step.status),
            int("rd.attempt", step.attempt.into()),
            int("rd.iteration", step.iteration.into()),
        ];
        if let Some(code) = step.exit_code {
            attributes.push(int("rd.exit_code", code.into()));
        }
        if let Some(loop_id) = &step.loop_id {
            attributes.push(string("rd.loop_id", loop_id));
        }
        Span {
            trace_id: self.context.trace_id.clone(),
            span_id: self.context.step_span_id(step.id),
            parent_span_id: Some(self.context.span_id.clone()),
            name: step.step_id.clone(),
            start: nanos(&step.started_at),
            end: nanos(step.finished_at.as_deref().unwrap_or(&step.started_at)),
            attributes,
            status: span_status(&step.status, None),
        }
    }

    fn run_span(&self, run: &RunRecord) -> Result<Span> {
        let workflow = run.workflow_name.as_ref().unwrap_or(&run.workflow_path);
        let mut attributes = vec![
            string("rd.run_id", &run.run_id),
            string("rd.workflow", workflow),
            string("rd.status", &run.status),
        ];
        for (key, value) in &run.tags {
            attributes.push(string(&format!("rd.tag.{key}"), value));
        }
        let params: std::collections::BTreeMap<String, String> =
            serde_json::from_str(&run.params_json)?;
        for (key, value) in &params {
            attributes.push(string(&format!("rd.param.{key}"), value));
        }
        Ok(Span {
            trace_id: self.context.trace_id.clone(),
            span_id: self.context.span_id.clone(),
            parent_span_id: self.context.parent_span_id.clone(),
            name: workflow.clone(),
            start: nanos(&run.started_at),
            end: nanos(run.finished_at.as_deref().unwrap_or(&run.started_at)),
            attributes,
            status: span_status(&run.status, run.error.as_deref()),
        })
    }

    // `ring` is deprecated for lacking post-quantum key exchange; see Cargo.toml.
    #[allow(deprecated)]
    fn send(&self, spans: Vec<Span>) -> Result<()> {
        let body = match self.config.protocol {
            Protocol::HttpProtobuf => encode_protobuf(&self.config.service, &spans)?,
            Protocol::HttpJson => serde_json::to_vec(&encode_json(&self.config.service, &spans))?,
        };
        let tls = ureq::tls::TlsConfig::builder()
            .unversioned_rustls_crypto_provider(Arc::new(rustls::crypto::ring::default_provider()))
            .build();
        let agent: ureq::Agent = ureq::Agent::config_builder()
            .timeout_global(Some(TIMEOUT))
            .tls_config(tls)
            .build()
            .into();
        let mut request = agent
            .post(&self.config.endpoint)
            .header("content-type", self.config.protocol.content_type());
        for (name, value) in &self.config.headers {
            request = request.header(name, value);
        }
        request.send(body)?;
        Ok(())
    }
}

const SCOPE: &str = "rustdag";
/// `SPAN_KIND_INTERNAL`.
const KIND: u8 = 1;

/// A span before it is encoded. IDs are hex.
struct Span {
    trace_id: String,
    span_id: String,
    parent_span_id: Option<String>,
    name: String,
    start: u64,
    end: u64,
    attributes: Vec<Attribute>,
    status: Status,
}

type Attribute = (String, AttrValue);

enum AttrValue {
    String(String),
    Int(i64),
}

struct Status {
    code: u8,
    message: String,
}

fn string(key: &str, value: &str) -> Attribute {
    (key.into(), AttrValue::String(value.into()))
}

fn int(key: &str, value: i64) -> Attribute {
    (key.into(), AttrValue::Int(value))
}

fn nanos(time: &str) -> u64 {
    time.parse::<jiff::Timestamp>()
        .ok()
        .and_then(|t| u64::try_from(t.as_nanosecond()).ok())
        .unwrap_or_default()
}

fn span_status(status: &str, error: Option<&str>) -> Status {
    let (code, message) = match status {
        db::SUCCEEDED => (1, None),
        db::FAILED | db::ABORTED => (2, error),
        _ => (0, None),
    };
    Status {
        code,
        message: message.unwrap_or_default().into(),
    }
}

fn encode_json(service: &str, spans: &[Span]) -> Value {
    // OTLP writes 64-bit integers as JSON strings.
    let attribute = |(key, value): &Attribute| match value {
        AttrValue::String(v) => json!({ "key": key, "value": { "stringValue": v } }),
        AttrValue::Int(v) => json!({ "key": key, "value": { "intValue": v.to_string() } }),
    };
    let spans: Vec<Value> = spans
        .iter()
        .map(|span| {
            let mut encoded = json!({
                "traceId": span.trace_id,
                "spanId": span.span_id,
                "name": span.name,
                "kind": KIND,
                "startTimeUnixNano": span.start.to_string(),
                "endTimeUnixNano": span.end.to_string(),
                "attributes": span.attributes.iter().map(attribute).collect::<Vec<_>>(),
                "status": { "code": span.status.code },
            });
            if let Some(parent) = &span.parent_span_id {
                encoded["parentSpanId"] = json!(parent);
            }
            if span.status.code == 2 {
                encoded["status"]["message"] = json!(span.status.message);
            }
            encoded
        })
        .collect();
    json!({ "resourceSpans": [{
        "resource": { "attributes": [attribute(&string("service.name", service))] },
        "scopeSpans": [{
            "scope": { "name": SCOPE, "version": env!("CARGO_PKG_VERSION") },
            "spans": spans,
        }],
    }] })
}

/// An `ExportTraceServiceRequest`. Field numbers are those of `opentelemetry-proto`.
fn encode_protobuf(service: &str, spans: &[Span]) -> Result<Vec<u8>> {
    let mut resource = Vec::new();
    put_attribute(&mut resource, 1, &string("service.name", service));

    let mut scope = Vec::new();
    put_bytes(&mut scope, 1, SCOPE.as_bytes());
    put_bytes(&mut scope, 2, env!("CARGO_PKG_VERSION").as_bytes());

    let mut scope_spans = Vec::new();
    put_bytes(&mut scope_spans, 1, &scope);
    for span in spans {
        let mut encoded = Vec::new();
        put_bytes(&mut encoded, 1, &decode_hex(&span.trace_id)?);
        put_bytes(&mut encoded, 2, &decode_hex(&span.span_id)?);
        if let Some(parent) = &span.parent_span_id {
            put_bytes(&mut encoded, 4, &decode_hex(parent)?);
        }
        put_bytes(&mut encoded, 5, span.name.as_bytes());
        put_uint(&mut encoded, 6, KIND.into());
        put_fixed64(&mut encoded, 7, span.start);
        put_fixed64(&mut encoded, 8, span.end);
        for attribute in &span.attributes {
            put_attribute(&mut encoded, 9, attribute);
        }
        let mut status = Vec::new();
        if !span.status.message.is_empty() {
            put_bytes(&mut status, 2, span.status.message.as_bytes());
        }
        if span.status.code != 0 {
            put_uint(&mut status, 3, span.status.code.into());
        }
        put_bytes(&mut encoded, 15, &status);
        put_bytes(&mut scope_spans, 2, &encoded);
    }

    let mut resource_spans = Vec::new();
    put_bytes(&mut resource_spans, 1, &resource);
    put_bytes(&mut resource_spans, 2, &scope_spans);

    let mut request = Vec::new();
    put_bytes(&mut request, 1, &resource_spans);
    Ok(request)
}

/// A `KeyValue`. The value is in a `oneof`, so it is written even if empty or zero.
fn put_attribute(out: &mut Vec<u8>, field: u32, (key, value): &Attribute) {
    let mut any = Vec::new();
    match value {
        AttrValue::String(v) => put_bytes(&mut any, 1, v.as_bytes()),
        // `int64` is a two's complement varint.
        AttrValue::Int(v) => put_uint(&mut any, 3, *v as u64),
    }
    let mut pair = Vec::new();
    put_bytes(&mut pair, 1, key.as_bytes());
    put_bytes(&mut pair, 2, &any);
    put_bytes(out, field, &pair);
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

fn put_tag(out: &mut Vec<u8>, field: u32, wire_type: u8) {
    put_varint(out, u64::from(field) << 3 | u64::from(wire_type));
}

fn put_uint(out: &mut Vec<u8>, field: u32, value: u64) {
    put_tag(out, field, 0);
    put_varint(out, value);
}

fn put_fixed64(out: &mut Vec<u8>, field: u32, value: u64) {
    put_tag(out, field, 1);
    out.extend(value.to_le_bytes());
}

/// A length-delimited field: bytes, a string or a message.
fn put_bytes(out: &mut Vec<u8>, field: u32, value: &[u8]) {
    put_tag(out, field, 2);
    put_varint(out, value.len() as u64);
    out.extend(value);
}

fn decode_hex(text: &str) -> Result<Vec<u8>> {
    if !text.len().is_multiple_of(2) || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        bail!("invalid hex ID `{text}`");
    }
    (0..text.len())
        .step_by(2)
        .map(|i| Ok(u8::from_str_radix(&text[i..i + 2], 16)?))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_traceparent() {
        let (trace, span) = ("0af7651916cd43dd8448eb211c80319c", "b7ad6b7169203331");
        let parsed = parse_traceparent(&format!("00-{trace}-{span}-01"));
        assert_eq!(parsed, Some((trace.into(), span.into(), 1)));
        for bad in [
            String::new(),
            format!("ff-{trace}-{span}-01"),
            format!("00-{trace}-{span}-01-extra"),
            format!("00-{}-{span}-01", "0".repeat(32)),
            format!("00-{trace}-{}-01", "0".repeat(16)),
            format!("00-{}-{span}-01", trace.to_uppercase()),
        ] {
            assert_eq!(parse_traceparent(&bad), None, "{bad}");
        }
    }

    #[test]
    fn step_span_ids_depend_on_the_run_and_survive_storage() {
        let context = |namespace: &str| -> Context {
            serde_json::from_value(json!({
                "trace_id": "0af7651916cd43dd8448eb211c80319c",
                "span_id": "b7ad6b7169203331",
                "flags": 1,
                "namespace": namespace,
            }))
            .unwrap()
        };
        let one = context("0000000000000001");
        assert_ne!(
            one.step_span_id(1),
            context("0000000000000002").step_span_id(1)
        );
        let stored: Context = serde_json::from_str(&serde_json::to_string(&one).unwrap()).unwrap();
        assert_eq!(stored.step_span_id(1), one.step_span_id(1));

        // A context stored before there was a namespace still loads.
        let old = r#"{"trace_id":"0af7651916cd43dd8448eb211c80319c","span_id":"b7ad6b7169203331","parent_span_id":null,"flags":1,"tracestate":null}"#;
        assert!(
            serde_json::from_str::<Context>(old)
                .unwrap()
                .namespace
                .is_empty()
        );
    }

    #[test]
    fn parses_protocol() {
        assert_eq!(Protocol::parse(None).unwrap(), Protocol::HttpProtobuf);
        assert_eq!(
            Protocol::parse(Some("http/protobuf")).unwrap(),
            Protocol::HttpProtobuf
        );
        assert_eq!(
            Protocol::parse(Some("http/json")).unwrap(),
            Protocol::HttpJson
        );
        assert!(Protocol::parse(Some("grpc")).is_err());
    }

    #[test]
    fn encodes_protobuf_values() {
        let encoded = |value| {
            let mut out = Vec::new();
            put_attribute(&mut out, 9, &("k".into(), value));
            out
        };
        assert_eq!(
            encoded(AttrValue::String(String::new())),
            [0x4a, 7, 0x0a, 1, b'k', 0x12, 2, 0x0a, 0]
        );
        assert_eq!(
            encoded(AttrValue::Int(0)),
            [0x4a, 7, 0x0a, 1, b'k', 0x12, 2, 0x18, 0]
        );
        let mut negative = vec![0x4a, 16, 0x0a, 1, b'k', 0x12, 11, 0x18];
        negative.extend([0xff; 9]);
        negative.push(1);
        assert_eq!(encoded(AttrValue::Int(-1)), negative);
    }

    #[test]
    fn parses_headers() {
        assert_eq!(
            parse_headers("authorization=Bearer%20a=b, x-key = 1 ,junk,p=100%"),
            [
                ("authorization".into(), "Bearer a=b".into()),
                ("x-key".into(), "1".into()),
                ("p".into(), "100%".into()),
            ]
        );
    }
}
