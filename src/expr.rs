//! `${...}` interpolation and the `when` / `until` expression language.

// Parts of this module are only used by the runner, which is not written yet.
#![allow(dead_code)]

use std::collections::BTreeMap;

use anyhow::{Result, bail};
use serde_json::Value;

/// Everything a `${...}` reference can resolve to.
#[derive(Debug, Clone, Default)]
pub struct EvalContext {
    pub run_id: String,
    pub params: BTreeMap<String, String>,
    /// Latest value per `step_id -> key`.
    pub outputs: BTreeMap<String, BTreeMap<String, String>>,
    pub loop_index: Option<u32>,
    /// `loop_id -> (iterations, exhausted)`.
    pub loop_meta: BTreeMap<String, (u32, bool)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Reference {
    RunId,
    Param(String),
    LoopIndex,
    Output { step: String, key: String },
    Iterations(String),
    Exhausted(String),
}

impl Reference {
    /// Parses the text between `${` and `}`. Returns `None` for anything that is
    /// not a rustdag reference, such as shell parameter expansions.
    fn parse(body: &str) -> Option<Self> {
        if body == "run.id" {
            return Some(Self::RunId);
        }
        if body == "loop.index" {
            return Some(Self::LoopIndex);
        }
        if let Some(name) = body.strip_prefix("params.") {
            return is_name(name).then(|| Self::Param(name.into()));
        }
        let (id, rest) = body.split_once('.')?;
        if !is_name(id) || matches!(id, "run" | "params" | "loop") {
            return None;
        }
        match rest {
            "iterations" => Some(Self::Iterations(id.into())),
            "exhausted" => Some(Self::Exhausted(id.into())),
            _ => {
                let key = rest.strip_prefix("output.")?;
                is_key(key).then(|| Self::Output {
                    step: id.into(),
                    key: key.into(),
                })
            }
        }
    }

    fn resolve(&self, ctx: &EvalContext) -> String {
        match self {
            Self::RunId => ctx.run_id.clone(),
            Self::Param(name) => ctx.params.get(name).cloned().unwrap_or_default(),
            Self::LoopIndex => ctx.loop_index.map(|i| i.to_string()).unwrap_or_default(),
            Self::Output { step, key } => ctx
                .outputs
                .get(step)
                .and_then(|keys| keys.get(key))
                .cloned()
                .unwrap_or_default(),
            Self::Iterations(id) => ctx
                .loop_meta
                .get(id)
                .map(|(iterations, _)| iterations.to_string())
                .unwrap_or_default(),
            Self::Exhausted(id) => ctx
                .loop_meta
                .get(id)
                .map(|(_, exhausted)| exhausted.to_string())
                .unwrap_or_default(),
        }
    }
}

/// A step ID or parameter name.
pub fn is_name(s: &str) -> bool {
    !s.is_empty()
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// An output key, which may also contain dots.
pub fn is_key(s: &str) -> bool {
    !s.is_empty()
        && s.chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.'))
}

/// Replaces rustdag references in `template`. Missing values become `""`;
/// any other `${...}` is left untouched for the shell.
pub fn interpolate(template: &str, ctx: &EvalContext) -> String {
    let mut out = String::with_capacity(template.len());
    let mut rest = template;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let found = after
            .find('}')
            .and_then(|end| Some((Reference::parse(&after[..end])?, end)));
        match found {
            Some((reference, end)) => {
                out.push_str(&reference.resolve(ctx));
                rest = &after[end + 1..];
            }
            None => {
                // Keep scanning inside, for cases like `${X:-${params.y}}`.
                out.push_str("${");
                rest = after;
            }
        }
    }
    out.push_str(rest);
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expr {
    Literal(String),
    /// A double-quoted string, interpolated when evaluated.
    Template(String),
    Reference(Reference),
    Not(Box<Expr>),
    Eq(Box<Expr>, Box<Expr>),
    Ne(Box<Expr>, Box<Expr>),
    And(Box<Expr>, Box<Expr>),
    Or(Box<Expr>, Box<Expr>),
}

impl Expr {
    /// The string value of the expression; logical results are `true` / `false`.
    pub fn value(&self, ctx: &EvalContext) -> String {
        match self {
            Self::Literal(s) => s.clone(),
            Self::Template(s) => interpolate(s, ctx),
            Self::Reference(r) => r.resolve(ctx),
            Self::Not(e) => (!e.is_true(ctx)).to_string(),
            Self::Eq(a, b) => (a.value(ctx) == b.value(ctx)).to_string(),
            Self::Ne(a, b) => (a.value(ctx) != b.value(ctx)).to_string(),
            Self::And(a, b) => (a.is_true(ctx) && b.is_true(ctx)).to_string(),
            Self::Or(a, b) => (a.is_true(ctx) || b.is_true(ctx)).to_string(),
        }
    }

    pub fn is_true(&self, ctx: &EvalContext) -> bool {
        !matches!(self.value(ctx).as_str(), "" | "false" | "0")
    }
}

const MAX_DEPTH: usize = 64;

/// Parses a `when` / `until` expression.
pub fn parse_expr(source: &str) -> Result<Expr> {
    let mut parser = Parser {
        rest: source,
        depth: 0,
    };
    let expr = parser.or()?;
    parser.skip_space();
    if !parser.rest.is_empty() {
        bail!("unexpected `{}`", parser.rest);
    }
    Ok(expr)
}

struct Parser<'a> {
    rest: &'a str,
    depth: usize,
}

impl Parser<'_> {
    fn skip_space(&mut self) {
        self.rest = self.rest.trim_start();
    }

    fn eat(&mut self, token: &str) -> bool {
        self.skip_space();
        match self.rest.strip_prefix(token) {
            Some(rest) => {
                self.rest = rest;
                true
            }
            None => false,
        }
    }

    fn or(&mut self) -> Result<Expr> {
        let mut left = self.and()?;
        let mut chain = 0;
        while self.eat("||") {
            chain += 1;
            self.check_depth(chain)?;
            left = Expr::Or(Box::new(left), Box::new(self.and()?));
        }
        Ok(left)
    }

    fn and(&mut self) -> Result<Expr> {
        let mut left = self.comparison()?;
        let mut chain = 0;
        while self.eat("&&") {
            chain += 1;
            self.check_depth(chain)?;
            left = Expr::And(Box::new(left), Box::new(self.comparison()?));
        }
        Ok(left)
    }

    fn comparison(&mut self) -> Result<Expr> {
        let left = self.unary()?;
        if self.eat("==") {
            Ok(Expr::Eq(Box::new(left), Box::new(self.unary()?)))
        } else if self.eat("!=") {
            Ok(Expr::Ne(Box::new(left), Box::new(self.unary()?)))
        } else {
            Ok(left)
        }
    }

    fn check_depth(&self, extra: usize) -> Result<()> {
        if self.depth + extra > MAX_DEPTH {
            bail!("expression is nested too deeply");
        }
        Ok(())
    }

    fn unary(&mut self) -> Result<Expr> {
        self.depth += 1;
        self.check_depth(0)?;
        let expr = self.primary();
        self.depth -= 1;
        expr
    }

    fn primary(&mut self) -> Result<Expr> {
        if self.eat("!") {
            return Ok(Expr::Not(Box::new(self.unary()?)));
        }
        if self.eat("(") {
            let inner = self.or()?;
            if !self.eat(")") {
                bail!("missing `)`");
            }
            return Ok(inner);
        }
        if self.eat("${") {
            let Some((body, rest)) = self.rest.split_once('}') else {
                bail!("missing `}}` after `${{`");
            };
            self.rest = rest;
            return Ok(Expr::Reference(reference(body)?));
        }
        if self.eat("'") {
            let Some((body, rest)) = self.rest.split_once('\'') else {
                bail!("unterminated string");
            };
            self.rest = rest;
            return Ok(Expr::Literal(body.into()));
        }
        if self.eat("\"") {
            return self.double_quoted();
        }
        self.bare_word()
    }

    /// The rest of a double-quoted string; `\"` and `\\` are escapes.
    fn double_quoted(&mut self) -> Result<Expr> {
        let mut text = String::new();
        let mut chars = self.rest.char_indices().peekable();
        while let Some((i, c)) = chars.next() {
            match c {
                '"' => {
                    self.rest = &self.rest[i + 1..];
                    check_template(&text)?;
                    return Ok(Expr::Template(text));
                }
                '\\' => match chars.next_if(|(_, c)| matches!(c, '"' | '\\')) {
                    Some((_, escaped)) => text.push(escaped),
                    None => text.push('\\'),
                },
                _ => text.push(c),
            }
        }
        bail!("unterminated string")
    }

    /// Only booleans and numbers may be written without quotes.
    fn bare_word(&mut self) -> Result<Expr> {
        self.skip_space();
        let end = self
            .rest
            .find(|c: char| !(c.is_ascii_alphanumeric() || matches!(c, '_' | '-' | '.')))
            .unwrap_or(self.rest.len());
        let (word, rest) = self.rest.split_at(end);
        if word.is_empty() {
            if self.rest.is_empty() {
                bail!("expression ends unexpectedly");
            }
            bail!("unexpected `{}`", self.rest);
        }
        if !matches!(word, "true" | "false") && word.parse::<f64>().is_err() {
            bail!("unexpected `{word}`; quote string literals");
        }
        self.rest = rest;
        Ok(Expr::Literal(word.into()))
    }
}

fn reference(body: &str) -> Result<Reference> {
    match Reference::parse(body) {
        Some(r) => Ok(r),
        None => bail!("unknown reference `${{{body}}}`"),
    }
}

fn check_template(text: &str) -> Result<()> {
    for part in text.split("${").skip(1) {
        let Some((body, _)) = part.split_once('}') else {
            bail!("missing `}}` after `${{`");
        };
        reference(body)?;
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
enum Segment {
    Field(String),
    Index(usize),
}

fn parse_json_path(path: &str) -> Option<Vec<Segment>> {
    let mut rest = path.strip_prefix('.')?;
    let mut segments = Vec::new();
    // `.` alone is the whole document.
    let mut expect_field = !rest.is_empty() && !rest.starts_with('[');
    while expect_field || !rest.is_empty() {
        if expect_field {
            let end = rest.find(['.', '[']).unwrap_or(rest.len());
            if end == 0 {
                return None;
            }
            segments.push(Segment::Field(rest[..end].into()));
            rest = &rest[end..];
            expect_field = false;
        } else if let Some(after) = rest.strip_prefix('.') {
            rest = after;
            expect_field = true;
        } else {
            let (index, after) = rest.strip_prefix('[')?.split_once(']')?;
            segments.push(Segment::Index(index.parse().ok()?));
            rest = after;
        }
    }
    Some(segments)
}

pub fn is_json_path(path: &str) -> bool {
    parse_json_path(path).is_some()
}

/// Looks up a dot path such as `.a.b[0].c`. Strings are returned unquoted,
/// `null` as `""`, and objects and arrays as compact JSON.
pub fn extract_json_path(value: &Value, path: &str) -> Option<String> {
    let mut current = value;
    for segment in parse_json_path(path)? {
        current = match segment {
            Segment::Field(name) => current.get(name.as_str())?,
            Segment::Index(index) => current.get(index)?,
        };
    }
    Some(match current {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        other => other.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ctx() -> EvalContext {
        let mut ctx = EvalContext {
            run_id: "r1".into(),
            loop_index: Some(2),
            ..Default::default()
        };
        ctx.params.insert("target".into(), "debug".into());
        ctx.outputs
            .entry("test".into())
            .or_default()
            .insert("result".into(), "pass".into());
        ctx.loop_meta.insert("fix".into(), (3, false));
        ctx
    }

    fn eval(source: &str) -> bool {
        parse_expr(source).unwrap().is_true(&ctx())
    }

    #[test]
    fn interpolates_every_namespace() {
        let text = "${run.id} ${params.target} ${loop.index} ${test.output.result} \
                    ${fix.iterations} ${fix.exhausted}";
        assert_eq!(interpolate(text, &ctx()), "r1 debug 2 pass 3 false");
    }

    #[test]
    fn missing_references_are_empty() {
        let text = "[${params.no}${skipped.output.k}${test.output.no}${nope.iterations}\
                    ${nope.exhausted}]";
        assert_eq!(interpolate(text, &ctx()), "[]");
        assert_eq!(
            interpolate("[${loop.index}]", &EvalContext::default()),
            "[]"
        );
    }

    #[test]
    fn preserves_shell_syntax() {
        let text = "$HOME ${FOO:-bar} ${#arr[@]} ${arr[0]} ${x%.txt} ${obj.name} ${open";
        assert_eq!(interpolate(text, &ctx()), text);
        assert_eq!(
            interpolate("${FOO:-${params.target}}", &ctx()),
            "${FOO:-debug}"
        );
    }

    #[test]
    fn does_not_reinterpolate_values() {
        let mut ctx = ctx();
        ctx.params.insert("target".into(), "${run.id}".into());
        assert_eq!(interpolate("${params.target}", &ctx), "${run.id}");
    }

    #[test]
    fn evaluates_operators() {
        assert!(eval("${test.output.result} == \"pass\""));
        assert!(eval("${test.output.result} != 'fail'"));
        assert!(eval("${fix.exhausted} != \"true\""));
        assert!(eval("\"${params.target}-${loop.index}\" == 'debug-2'"));
        assert!(eval("${loop.index} == 2"));
        assert!(eval("!${missing.output.k} && ${run.id}"));
        assert!(eval("false || true && true"));
        assert!(!eval("(false || true) && false"));
        assert!(eval("!(${run.id} == 'x')"));
        assert!(eval("!!'yes'"));
        assert!(eval("'a && b' == \"a && b\""));
        assert!(eval("\"say \\\"hi\\\"\" == 'say \"hi\"'"));
        assert!(eval("'${run.id}' != ${run.id}"));
    }

    #[test]
    fn bare_truthiness() {
        for falsy in ["''", "false", "0", "${missing.output.k}"] {
            assert!(!eval(falsy), "{falsy}");
        }
        for truthy in ["true", "1", "'no'", "${params.target}"] {
            assert!(eval(truthy), "{truthy}");
        }
    }

    #[test]
    fn rejects_bad_expressions() {
        let deep = format!("{}true{}", "(".repeat(1000), ")".repeat(1000));
        for source in [
            "",
            "==",
            "true &&",
            "(true",
            "true)",
            "'open",
            "\"open",
            "pass == 'pass'",
            "'a' = 'a'",
            "'a' == 'a' == 'a'",
            "${FOO:-bar}",
            "\"${nope}\"",
            "${unclosed",
            deep.as_str(),
        ] {
            assert!(parse_expr(source).is_err(), "{source}");
        }
    }

    #[test]
    fn extracts_json_paths() {
        let value = json!({
            "a": { "b": [ { "c": "x" }, { "c": 2 } ] },
            "items": [ true, null ],
        });
        let get = |path| extract_json_path(&value, path);
        assert_eq!(get(".a.b[0].c").as_deref(), Some("x"));
        assert_eq!(get(".a.b[1].c").as_deref(), Some("2"));
        assert_eq!(get(".items[0]").as_deref(), Some("true"));
        assert_eq!(get(".items[1]").as_deref(), Some(""));
        assert_eq!(get(".a.b[1]").as_deref(), Some(r#"{"c":2}"#));
        assert_eq!(get(".a.none"), None);
        assert_eq!(get(".items[9]"), None);
        assert_eq!(extract_json_path(&json!([1]), ".[0]").as_deref(), Some("1"));
        assert_eq!(extract_json_path(&json!("s"), ".").as_deref(), Some("s"));
        for bad in ["a", "..a", ".a.", ".a[", ".a[x]", ".a[0]b", ""] {
            assert!(!is_json_path(bad), "{bad}");
        }
    }
}
