//! Best-effort OpenTelemetry tracing over OTLP/HTTP with JSON.
//!
//! A run keeps one trace context in the database, so every process that works on
//! it adds to the same trace. Step spans are built from `step_runs` rows once they
//! have finished; rows that could not be exported are tried again later.

use std::cell::Cell;
use std::io::Read;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::db::{self, Db, RunRecord, StepRun};

/// Bounds how long an unreachable collector can hold up a run.
const TIMEOUT: Duration = Duration::from_secs(2);
const SAMPLED: u8 = 1;

struct Config {
    endpoint: String,
    headers: Vec<(String, String)>,
    service: String,
}

impl Config {
    /// `None` unless an OTLP endpoint is set.
    fn from_env() -> Option<Self> {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
        let endpoint = var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT").or_else(|| {
            var("OTEL_EXPORTER_OTLP_ENDPOINT")
                .map(|base| format!("{}/v1/traces", base.trim_end_matches('/')))
        })?;
        Some(Self {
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
            let mut spans: Vec<Value> = steps.iter().map(|s| self.step_span(s)).collect();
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

    fn step_span(&self, step: &StepRun) -> Value {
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
        json!({
            "traceId": self.context.trace_id,
            "spanId": self.context.step_span_id(step.id),
            "parentSpanId": self.context.span_id,
            "name": step.step_id,
            "kind": 1,
            "startTimeUnixNano": nanos(&step.started_at),
            "endTimeUnixNano": nanos(step.finished_at.as_deref().unwrap_or(&step.started_at)),
            "attributes": attributes,
            "status": span_status(&step.status, None),
        })
    }

    fn run_span(&self, run: &RunRecord) -> Result<Value> {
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
        let mut span = json!({
            "traceId": self.context.trace_id,
            "spanId": self.context.span_id,
            "name": workflow,
            "kind": 1,
            "startTimeUnixNano": nanos(&run.started_at),
            "endTimeUnixNano": nanos(run.finished_at.as_deref().unwrap_or(&run.started_at)),
            "attributes": attributes,
            "status": span_status(&run.status, run.error.as_deref()),
        });
        if let Some(parent) = &self.context.parent_span_id {
            span["parentSpanId"] = json!(parent);
        }
        Ok(span)
    }

    // `ring` is deprecated for lacking post-quantum key exchange; see Cargo.toml.
    #[allow(deprecated)]
    fn send(&self, spans: Vec<Value>) -> Result<()> {
        let body = json!({ "resourceSpans": [{
            "resource": { "attributes": [string("service.name", &self.config.service)] },
            "scopeSpans": [{
                "scope": { "name": "rustdag", "version": env!("CARGO_PKG_VERSION") },
                "spans": spans,
            }],
        }] });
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
            .header("content-type", "application/json");
        for (name, value) in &self.config.headers {
            request = request.header(name, value);
        }
        request.send(serde_json::to_vec(&body)?)?;
        Ok(())
    }
}

fn string(key: &str, value: &str) -> Value {
    json!({ "key": key, "value": { "stringValue": value } })
}

/// OTLP writes 64-bit integers as JSON strings.
fn int(key: &str, value: i64) -> Value {
    json!({ "key": key, "value": { "intValue": value.to_string() } })
}

fn nanos(time: &str) -> String {
    time.parse::<jiff::Timestamp>()
        .map(|t| t.as_nanosecond())
        .unwrap_or_default()
        .to_string()
}

fn span_status(status: &str, error: Option<&str>) -> Value {
    match status {
        db::SUCCEEDED => json!({ "code": 1 }),
        db::FAILED | db::ABORTED => json!({ "code": 2, "message": error.unwrap_or_default() }),
        _ => json!({ "code": 0 }),
    }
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
