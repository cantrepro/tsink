use regex::Regex;
use regex_syntax::ast::parse::Parser;
use regex_syntax::hir::{literal::Extractor, translate::Translator, Hir};

use crate::storage::{SeriesMatcher, SeriesMatcherOp, SeriesSelection};
use crate::validation::{validate_label_name, validate_label_value, validate_metric};
use crate::{Label, Result, TsinkError};

const MATCHER_LITERAL_SET_LIMIT: usize = 64;

/// Discovery, removal and replacement must agree on how a key matches.
/// Validate and compile even if the database has no candidate keys.
pub(crate) struct CompiledSelection<'a> {
    pub(crate) selection: &'a SeriesSelection,
    pub(crate) range: Option<(i64, i64)>,
    pub(crate) matchers: Vec<CompiledSeriesMatcher>,
}

impl SeriesSelection {
    pub(crate) fn compile(&self) -> Result<CompiledSelection<'_>> {
        if let Some(metric) = &self.metric {
            validate_metric(metric)?;
        }
        Ok(CompiledSelection {
            selection: self,
            range: self.normalized_time_range()?,
            matchers: compile_series_matchers(&self.matchers)?,
        })
    }
}

impl CompiledSelection<'_> {
    pub(crate) fn matches_key(&self, metric: &str, labels: &[Label]) -> bool {
        self.selection.metric.as_ref().is_none_or(|m| m == metric)
            && self.matchers.iter().all(|matcher| matcher.matches(labels))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct CompiledSeriesMatcher {
    pub(crate) name: String,
    pub(crate) op: SeriesMatcherOp,
    pub(crate) value: String,
    pub(crate) regex: Option<Regex>,
    pub(crate) matches_empty: bool,
    pub(crate) finite_literal_values: Option<Vec<String>>,
}

impl CompiledSeriesMatcher {
    pub(crate) fn matches_value(&self, actual: &str) -> bool {
        match self.op {
            SeriesMatcherOp::Equal => actual == self.value,
            SeriesMatcherOp::NotEqual => actual != self.value,
            SeriesMatcherOp::RegexMatch => self
                .regex
                .as_ref()
                .is_some_and(|regex| regex.is_match(actual)),
            SeriesMatcherOp::RegexNoMatch => !self
                .regex
                .as_ref()
                .is_some_and(|regex| regex.is_match(actual)),
        }
    }

    pub(crate) fn matches(&self, labels: &[Label]) -> bool {
        let actual = labels
            .iter()
            .find(|label| label.name == self.name)
            .map(|label| label.value.as_str());

        self.matches_value(actual.unwrap_or(""))
    }
}

// Literal extraction is only a planning optimization. Bound both the
// number and length of expanded alternatives. Look assertions may be
// ignored by the extractor, so verify each candidate against the regex.
fn finite_values(hir: &Hir, regex: &Regex) -> Option<Vec<String>> {
    let literals = Extractor::new()
        .limit_total(MATCHER_LITERAL_SET_LIMIT)
        .limit_literal_len(1024)
        .extract(hir);
    if !literals.is_exact() {
        return None;
    }
    let mut values = Vec::new();
    for literal in literals.literals()? {
        let text = std::str::from_utf8(literal.as_bytes()).ok()?;
        if regex.is_match(text) {
            values.push(text.to_owned());
        }
    }
    values.sort_unstable();
    values.dedup();
    Some(values)
}

pub(crate) fn compile_series_matchers(
    matchers: &[SeriesMatcher],
) -> Result<Vec<CompiledSeriesMatcher>> {
    let mut compiled = Vec::with_capacity(matchers.len());
    for matcher in matchers {
        // An impossible key would behave as a missing label on every series,
        // including when this selection is used for deletion.
        validate_label_name(&matcher.name)?;

        let (regex, finite_literal_values) = match matcher.op {
            SeriesMatcherOp::RegexMatch | SeriesMatcherOp::RegexNoMatch => {
                let invalid = |reason: String| {
                    TsinkError::InvalidConfiguration(format!(
                        "invalid matcher regex '{}': {reason}",
                        matcher.value
                    ))
                };
                // Parse in isolation first so unmatched parentheses cannot
                // escape the grouping around the anchored expression.
                let parsed = Parser::new()
                    .parse_with_comments(&matcher.value)
                    .map_err(|e| invalid(e.to_string()))?;
                let hir = Translator::new()
                    .translate(&matcher.value, &parsed.ast)
                    .map_err(|e| invalid(e.to_string()))?;
                // A trailing verbose-mode comment would swallow the closing
                // group and anchor. Only trim a comment identified by the parser.
                let pattern = match parsed.comments.last() {
                    Some(c) if c.span.end.offset == matcher.value.len() => {
                        &matcher.value[..c.span.start.offset]
                    }
                    _ => &matcher.value,
                };
                let regex = Regex::new(&format!(r"\A(?:{pattern})\z"))
                    .map_err(|e| invalid(e.to_string()))?;
                let literals = finite_values(&hir, &regex);
                (Some(regex), literals)
            }
            SeriesMatcherOp::Equal | SeriesMatcherOp::NotEqual => {
                validate_label_value(&matcher.value)?;
                (None, None)
            }
        };

        let matches_empty = match matcher.op {
            SeriesMatcherOp::Equal => matcher.value.is_empty(),
            SeriesMatcherOp::NotEqual => !matcher.value.is_empty(),
            SeriesMatcherOp::RegexMatch => regex.as_ref().is_some_and(|regex| regex.is_match("")),
            SeriesMatcherOp::RegexNoMatch => {
                !regex.as_ref().is_some_and(|regex| regex.is_match(""))
            }
        };
        compiled.push(CompiledSeriesMatcher {
            name: matcher.name.clone(),
            op: matcher.op,
            value: matcher.value.clone(),
            regex,
            matches_empty,
            finite_literal_values,
        });
    }
    Ok(compiled)
}
