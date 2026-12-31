//! Workflow definitions: YAML parsing, validation and parameters.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};
use serde::de::value::MapAccessDeserializer;
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};

use crate::expr::{EvalContext, interpolate, is_json_path, is_key, is_name, parse_expr};

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowSpec {
    pub name: Option<String>,
    pub description: Option<String>,
    pub shell: Option<String>,
    pub working_dir: Option<String>,
    /// Only one run at a time may hold the same key.
    pub concurrency_key: Option<String>,
    #[serde(default)]
    pub params: BTreeMap<String, ParamDef>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub steps: Vec<StepSpec>,
    #[serde(default)]
    pub on_exit: Vec<OnExitStepSpec>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StepSpec {
    pub id: String,
    #[serde(default)]
    pub depends: Vec<String>,
    pub working_dir: Option<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    pub when: Option<String>,
    pub run: Option<String>,
    #[serde(default)]
    pub outputs: BTreeMap<String, OutputExtract>,
    #[serde(rename = "loop")]
    pub loop_spec: Option<LoopSpec>,
    pub wait: Option<WaitSpec>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WaitSpec {
    pub prompt: Option<String>,
}

impl<'de> Deserialize<'de> for WaitSpec {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct WaitVisitor;

        impl<'de> Visitor<'de> for WaitVisitor {
            type Value = WaitSpec;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("`true` or `{ prompt: ... }`")
            }

            fn visit_bool<E: de::Error>(self, v: bool) -> Result<WaitSpec, E> {
                if v {
                    Ok(WaitSpec::default())
                } else {
                    Err(E::custom("`wait` must be `true` or `{ prompt: ... }`"))
                }
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<WaitSpec, A::Error> {
                #[derive(Deserialize)]
                #[serde(deny_unknown_fields)]
                struct WaitObj {
                    prompt: Option<String>,
                }
                let obj = WaitObj::deserialize(MapAccessDeserializer::new(map))?;
                Ok(WaitSpec { prompt: obj.prompt })
            }
        }

        deserializer.deserialize_any(WaitVisitor)
    }
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OnExitStepSpec {
    pub id: String,
    pub working_dir: Option<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    pub when: Option<String>,
    pub run: String,
    #[serde(default)]
    pub outputs: BTreeMap<String, OutputExtract>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputExtract {
    pub json: String,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoopSpec {
    pub max: u32,
    pub until: Option<String>,
    #[serde(default)]
    pub on_exhaust: OnExhaust,
    #[serde(default)]
    pub steps: Vec<StepSpec>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnExhaust {
    #[default]
    Fail,
    Continue,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ParamType {
    #[default]
    String,
    Int,
    Bool,
}

impl ParamType {
    fn check(self, value: &str) -> Result<()> {
        match self {
            Self::String => {}
            Self::Int if value.parse::<i64>().is_ok() => {}
            Self::Bool if matches!(value, "true" | "false") => {}
            Self::Int => bail!("expected an int, got `{value}`"),
            Self::Bool => bail!("expected `true` or `false`, got `{value}`"),
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(untagged)]
pub enum Scalar {
    Bool(bool),
    Int(i64),
    String(String),
}

impl fmt::Display for Scalar {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bool(b) => b.fmt(f),
            Self::Int(i) => i.fmt(f),
            Self::String(s) => s.fmt(f),
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TypedParam {
    #[serde(rename = "type", default)]
    pub ty: ParamType,
    pub default: Option<Scalar>,
    #[serde(default)]
    pub required: bool,
}

/// Either a scalar default (`retries: 3`) or a typed object.
#[derive(Debug, Clone)]
pub enum ParamDef {
    Scalar(Option<Scalar>),
    Typed(TypedParam),
}

impl ParamDef {
    fn ty(&self) -> ParamType {
        match self {
            Self::Scalar(Some(Scalar::Bool(_))) => ParamType::Bool,
            Self::Scalar(Some(Scalar::Int(_))) => ParamType::Int,
            Self::Scalar(_) => ParamType::String,
            Self::Typed(p) => p.ty,
        }
    }

    fn default_value(&self) -> Option<String> {
        match self {
            Self::Scalar(value) => value.as_ref(),
            Self::Typed(p) => p.default.as_ref(),
        }
        .map(Scalar::to_string)
    }

    fn required(&self) -> bool {
        matches!(self, Self::Typed(p) if p.required)
    }
}

// Hand-written so that mistakes inside a typed object are reported precisely.
impl<'de> Deserialize<'de> for ParamDef {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ParamVisitor;

        impl<'de> Visitor<'de> for ParamVisitor {
            type Value = ParamDef;

            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a string, int, bool, null or `{ type, default, required }`")
            }

            fn visit_bool<E: de::Error>(self, v: bool) -> Result<ParamDef, E> {
                Ok(ParamDef::Scalar(Some(Scalar::Bool(v))))
            }

            fn visit_i64<E: de::Error>(self, v: i64) -> Result<ParamDef, E> {
                Ok(ParamDef::Scalar(Some(Scalar::Int(v))))
            }

            fn visit_u64<E: de::Error>(self, v: u64) -> Result<ParamDef, E> {
                let v = i64::try_from(v).map_err(E::custom)?;
                self.visit_i64(v)
            }

            fn visit_str<E: de::Error>(self, v: &str) -> Result<ParamDef, E> {
                Ok(ParamDef::Scalar(Some(Scalar::String(v.into()))))
            }

            fn visit_unit<E: de::Error>(self) -> Result<ParamDef, E> {
                Ok(ParamDef::Scalar(None))
            }

            fn visit_none<E: de::Error>(self) -> Result<ParamDef, E> {
                Ok(ParamDef::Scalar(None))
            }

            fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<ParamDef, A::Error> {
                TypedParam::deserialize(MapAccessDeserializer::new(map)).map(ParamDef::Typed)
            }
        }

        deserializer.deserialize_any(ParamVisitor)
    }
}

/// The indexes of `steps` in execution order. Among ready steps, the one
/// declared first runs first.
pub fn topo_order(steps: &[StepSpec]) -> Result<Vec<usize>> {
    let index: HashMap<&str, usize> = steps
        .iter()
        .enumerate()
        .map(|(i, s)| (s.id.as_str(), i))
        .collect();
    let mut waiting = vec![0; steps.len()];
    let mut dependents = vec![Vec::new(); steps.len()];
    for (i, step) in steps.iter().enumerate() {
        for dep in &step.depends {
            let Some(&d) = index.get(dep.as_str()) else {
                bail!("step `{}` depends on unknown step `{dep}`", step.id);
            };
            waiting[i] += 1;
            dependents[d].push(i);
        }
    }
    let mut ready: BTreeSet<usize> = (0..steps.len()).filter(|&i| waiting[i] == 0).collect();
    let mut order = Vec::with_capacity(steps.len());
    while let Some(i) = ready.pop_first() {
        order.push(i);
        for &next in &dependents[i] {
            waiting[next] -= 1;
            if waiting[next] == 0 {
                ready.insert(next);
            }
        }
    }
    if order.len() < steps.len() {
        let stuck: Vec<&str> = (0..steps.len())
            .filter(|&i| waiting[i] > 0)
            .map(|i| steps[i].id.as_str())
            .collect();
        bail!("dependency cycle involving steps: {}", stuck.join(", "));
    }
    Ok(order)
}

fn check_id<'a>(id: &'a str, seen: &mut BTreeSet<&'a str>) -> Result<()> {
    if !is_name(id) {
        bail!("invalid step ID `{id}`: use letters, digits, `_` and `-`");
    }
    if matches!(id, "run" | "params" | "loop") {
        bail!("step ID `{id}` is reserved");
    }
    if !seen.insert(id) {
        bail!("duplicate step ID `{id}`");
    }
    Ok(())
}

fn check_body(
    id: &str,
    when: Option<&str>,
    outputs: &BTreeMap<String, OutputExtract>,
) -> Result<()> {
    if let Some(when) = when {
        parse_expr(when).with_context(|| format!("step `{id}`: invalid `when`"))?;
    }
    for (key, output) in outputs {
        if !is_key(key) {
            bail!("step `{id}`: invalid output key `{key}`");
        }
        if !is_json_path(&output.json) {
            bail!(
                "step `{id}`: invalid JSON path `{}` for output `{key}`",
                output.json
            );
        }
    }
    Ok(())
}

fn check_step(step: &StepSpec) -> Result<()> {
    let id = &step.id;
    let kinds = usize::from(step.run.is_some())
        + usize::from(step.loop_spec.is_some())
        + usize::from(step.wait.is_some());
    if kinds == 0 {
        bail!("step `{id}` needs `run`, `loop`, or `wait`");
    }
    if kinds > 1 {
        bail!("step `{id}` can only have one of `run`, `loop`, or `wait`");
    }
    if step.run.is_none() && !step.outputs.is_empty() {
        bail!("step `{id}`: `outputs` is only valid with `run`");
    }
    check_body(id, step.when.as_deref(), &step.outputs)
}

impl WorkflowSpec {
    /// Parses and validates a workflow.
    pub fn parse(yaml: &str) -> Result<Self> {
        let spec: Self =
            serde_saphyr::from_str(yaml).map_err(|e| anyhow!("invalid workflow YAML: {e}"))?;
        spec.validate()?;
        Ok(spec)
    }

    /// Reads a workflow file, returning the spec and its source.
    pub fn load(path: &Path) -> Result<(Self, String)> {
        let yaml = std::fs::read_to_string(path)
            .with_context(|| format!("cannot read workflow {}", path.display()))?;
        let spec =
            Self::parse(&yaml).with_context(|| format!("invalid workflow {}", path.display()))?;
        Ok((spec, yaml))
    }

    pub fn shell(&self) -> &str {
        self.shell.as_deref().unwrap_or("bash")
    }

    /// The `concurrency_key` of a run with these parameters.
    pub fn lock_key(&self, params: &BTreeMap<String, String>) -> Option<String> {
        let ctx = EvalContext {
            params: params.clone(),
            ..EvalContext::default()
        };
        self.concurrency_key
            .as_deref()
            .map(|key| interpolate(key, &ctx))
    }

    fn check_concurrency_key(&self) -> Result<()> {
        let Some(key) = &self.concurrency_key else {
            return Ok(());
        };
        if key.is_empty() {
            bail!("`concurrency_key` must not be empty");
        }
        for part in key.split("${").skip(1) {
            let Some((body, _)) = part.split_once('}') else {
                bail!("`concurrency_key`: missing `}}` after `${{`");
            };
            if !body
                .strip_prefix("params.")
                .is_some_and(|name| self.params.contains_key(name))
            {
                bail!("`concurrency_key` can only refer to declared parameters, not `${{{body}}}`");
            }
        }
        Ok(())
    }

    /// Whether `id` names a top-level, loop child or `on_exit` step.
    pub fn has_step(&self, id: &str) -> bool {
        let in_loop = |s: &StepSpec| {
            s.loop_spec
                .as_ref()
                .is_some_and(|l| l.steps.iter().any(|c| c.id == id))
        };
        self.steps.iter().any(|s| s.id == id || in_loop(s))
            || self.on_exit.iter().any(|s| s.id == id)
    }

    pub fn validate(&self) -> Result<()> {
        if self.shell().trim().is_empty() {
            bail!("`shell` must not be empty");
        }
        for (name, def) in &self.params {
            if !is_name(name) {
                bail!("invalid parameter name `{name}`");
            }
            if let Some(default) = def.default_value() {
                def.ty()
                    .check(&default)
                    .with_context(|| format!("default of parameter `{name}`"))?;
            }
        }
        self.check_concurrency_key()?;
        if self.steps.is_empty() {
            bail!("`steps` must not be empty");
        }

        let mut seen = BTreeSet::new();
        for step in &self.steps {
            check_id(&step.id, &mut seen)?;
            check_step(step)?;
            let Some(body) = &step.loop_spec else {
                continue;
            };
            let id = &step.id;
            if body.max == 0 {
                bail!("step `{id}`: `loop.max` must be at least 1");
            }
            if body.steps.is_empty() {
                bail!("step `{id}`: `loop.steps` must not be empty");
            }
            if let Some(until) = &body.until {
                parse_expr(until).with_context(|| format!("step `{id}`: invalid `until`"))?;
            }
            for child in &body.steps {
                check_id(&child.id, &mut seen)?;
                if child.loop_spec.is_some() {
                    bail!("step `{}`: nested loops are not supported", child.id);
                }
                check_step(child)?;
            }
            topo_order(&body.steps).with_context(|| format!("in loop `{id}`"))?;
        }
        for step in &self.on_exit {
            check_id(&step.id, &mut seen)?;
            check_body(&step.id, step.when.as_deref(), &step.outputs)?;
        }
        topo_order(&self.steps)?;
        Ok(())
    }

    /// Applies defaults and command-line overrides; the last override wins.
    /// Parameters without a value resolve to `""`.
    pub fn resolve_params(
        &self,
        cli_params: &[(String, String)],
    ) -> Result<BTreeMap<String, String>> {
        let mut given = BTreeMap::new();
        for (name, value) in cli_params {
            if !self.params.contains_key(name) {
                let known: Vec<&str> = self.params.keys().map(String::as_str).collect();
                bail!(
                    "unknown parameter `{name}` (declared: {})",
                    if known.is_empty() {
                        "none".into()
                    } else {
                        known.join(", ")
                    }
                );
            }
            given.insert(name, value);
        }
        let mut resolved = BTreeMap::new();
        for (name, def) in &self.params {
            let value = given
                .get(name)
                .map(|v| v.to_string())
                .or_else(|| def.default_value());
            let value = match value {
                Some(value) => {
                    def.ty()
                        .check(&value)
                        .with_context(|| format!("parameter `{name}`"))?;
                    value
                }
                None if def.required() => {
                    bail!("missing required parameter `{name}` (use --param {name}=...)")
                }
                None => String::new(),
            };
            resolved.insert(name.clone(), value);
        }
        Ok(resolved)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn error(yaml: &str) -> String {
        format!("{:#}", WorkflowSpec::parse(yaml).unwrap_err())
    }

    fn pairs(list: &[(&str, &str)]) -> Vec<(String, String)> {
        list.iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn parses_the_spec_example() {
        let spec_md = include_str!("../SPEC.md");
        let yaml = spec_md
            .split("```yaml\n")
            .nth(1)
            .and_then(|s| s.split("```").next())
            .unwrap();
        let spec = WorkflowSpec::parse(yaml).unwrap();
        assert_eq!(spec.name.as_deref(), Some("example"));
        assert_eq!(spec.shell(), "bash");
        assert_eq!(spec.env["TARGET"], "${params.target}");
        let body = spec.steps[2].loop_spec.as_ref().unwrap();
        assert_eq!((body.max, body.on_exhaust), (3, OnExhaust::Fail));
        assert_eq!(spec.steps[1].outputs["first"].json, ".items[0].name");
        assert_eq!(topo_order(&spec.steps).unwrap(), [0, 1, 2, 3]);
        assert!(spec.has_step("test") && spec.has_step("cleanup") && !spec.has_step("x"));
        let params = spec.resolve_params(&[]).unwrap();
        assert_eq!(params["target"], "debug");
        assert_eq!(params["retries"], "3");
    }

    #[test]
    fn orders_by_dependencies() {
        let spec = WorkflowSpec::parse(
            "steps:\n- {id: c, depends: [b, b], run: x}\n- {id: b, depends: [a], run: x}\n- {id: a, run: x}\n",
        )
        .unwrap();
        assert_eq!(topo_order(&spec.steps).unwrap(), [2, 1, 0]);
    }

    #[test]
    fn rejects_invalid_workflows() {
        let cases = [
            ("name: x", "`steps` must not be empty"),
            ("steps: []", "`steps` must not be empty"),
            ("steps: [{id: '', run: x}]", "invalid step ID"),
            ("steps: [{id: a.b, run: x}]", "invalid step ID"),
            ("steps: [{id: params, run: x}]", "reserved"),
            ("steps: [{id: a, run: x}, {id: a, run: x}]", "duplicate"),
            (
                "steps: [{id: a, run: x}, {id: l, loop: {max: 1, steps: [{id: a, run: x}]}}]",
                "duplicate",
            ),
            (
                "steps: [{id: a, run: x}]\non_exit: [{id: a, run: x}]",
                "duplicate",
            ),
            ("steps: [{id: a}]", "needs `run`, `loop`, or `wait`"),
            (
                "steps: [{id: a, run: x, loop: {max: 1, steps: [{id: b, run: x}]}}]",
                "can only have one of `run`, `loop`, or `wait`",
            ),
            (
                "steps: [{id: a, wait: false}]",
                "`wait` must be `true` or `{ prompt: ... }`",
            ),
            (
                "steps: [{id: a, run: x, wait: true}]",
                "can only have one of `run`, `loop`, or `wait`",
            ),
            (
                "steps: [{id: a, wait: true, loop: {max: 1, steps: [{id: b, run: x}]}}]",
                "can only have one of `run`, `loop`, or `wait`",
            ),
            (
                "steps: [{id: a, wait: true, outputs: {k: {json: .x}}}]",
                "`outputs` is only valid with `run`",
            ),
            ("steps: [{id: a, wait: {foo: 1}}]", "foo"),
            (
                "steps: [{id: a, loop: {max: 0, steps: [{id: b, run: x}]}}]",
                "at least 1",
            ),
            ("steps: [{id: a, loop: {max: 1}}]", "`loop.steps`"),
            (
                "steps: [{id: a, loop: {max: 1, steps: [{id: b, loop: {max: 1, steps: [{id: c, run: x}]}}]}}]",
                "nested loops",
            ),
            ("steps: [{id: a, depends: [z], run: x}]", "unknown step `z`"),
            (
                "steps: [{id: a, run: x}, {id: l, loop: {max: 1, steps: [{id: b, depends: [a], run: x}]}}]",
                "unknown step `a`",
            ),
            (
                "steps: [{id: a, depends: [b], run: x}, {id: l, loop: {max: 1, steps: [{id: b, run: x}]}}]",
                "unknown step `b`",
            ),
            ("steps: [{id: a, depends: [a], run: x}]", "cycle"),
            (
                "steps: [{id: a, depends: [b], run: x}, {id: b, depends: [a], run: x}]",
                "cycle",
            ),
            (
                "steps: [{id: l, loop: {max: 1, steps: [{id: a, depends: [a], run: x}]}}]",
                "cycle",
            ),
            ("steps: [{id: a, run: x, when: '== 1'}]", "invalid `when`"),
            (
                "steps: [{id: a, loop: {max: 1, until: '(', steps: [{id: b, run: x}]}}]",
                "invalid `until`",
            ),
            (
                "steps: [{id: a, run: x, outputs: {k: {json: nodot}}}]",
                "invalid JSON path",
            ),
            ("steps: [{id: a, run: x, typo: 1}]", "typo"),
            (
                "params: {n: {type: float}}\nsteps: [{id: a, run: x}]",
                "float",
            ),
            (
                "params: {n: {type: int, default: abc}}\nsteps: [{id: a, run: x}]",
                "expected an int",
            ),
            ("steps: [", "invalid workflow YAML"),
        ];
        for (yaml, expected) in cases {
            let message = error(yaml);
            assert!(message.contains(expected), "{yaml}\n  got: {message}");
        }
    }

    #[test]
    fn parses_wait_steps() {
        let spec = WorkflowSpec::parse(
            r#"
steps:
  - id: approve_bool
    wait: true
  - id: approve_prompt
    wait: { prompt: "Approve deploy?" }
  - id: approve_empty
    wait: {}
  - id: retry
    loop:
      max: 2
      steps:
        - id: inner_wait
          wait: { prompt: "Continue loop?" }
"#,
        )
        .unwrap();
        assert_eq!(spec.steps[0].wait, Some(WaitSpec { prompt: None }));
        assert_eq!(
            spec.steps[1].wait,
            Some(WaitSpec {
                prompt: Some("Approve deploy?".into())
            })
        );
        assert_eq!(spec.steps[2].wait, Some(WaitSpec { prompt: None }));
        let body = spec.steps[3].loop_spec.as_ref().unwrap();
        assert_eq!(
            body.steps[0].wait,
            Some(WaitSpec {
                prompt: Some("Continue loop?".into())
            })
        );
    }

    #[test]
    fn resolves_params() {
        let spec = WorkflowSpec::parse(
            r#"
params:
  text: hello
  count: 3
  flag: false
  none:
  must: { type: int, required: true }
  opt: { type: bool }
  quoted: { type: string, default: "007" }
env: { NUMBER: 3 }
steps: [{id: a, run: x}]
"#,
        )
        .unwrap();
        assert_eq!(spec.env["NUMBER"], "3");

        let params = spec.resolve_params(&pairs(&[("must", "5")])).unwrap();
        let expected = pairs(&[
            ("count", "3"),
            ("flag", "false"),
            ("must", "5"),
            ("none", ""),
            ("opt", ""),
            ("quoted", "007"),
            ("text", "hello"),
        ]);
        assert_eq!(params, expected.into_iter().collect());

        let params = spec
            .resolve_params(&pairs(&[("must", "1"), ("count", "4"), ("count", "9")]))
            .unwrap();
        assert_eq!(params["count"], "9");

        for (given, expected) in [
            (vec![], "missing required parameter `must`"),
            (vec![("must", "x")], "expected an int"),
            (vec![("must", "1"), ("count", "x")], "expected an int"),
            (vec![("must", "1"), ("flag", "yes")], "`true` or `false`"),
            (vec![("nope", "1")], "unknown parameter `nope`"),
        ] {
            let message = format!("{:#}", spec.resolve_params(&pairs(&given)).unwrap_err());
            assert!(message.contains(expected), "{message}");
        }
    }
}
