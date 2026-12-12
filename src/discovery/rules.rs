//! Normalize user rules to a directory scope plus local predicates. Labels and
//! text matching stay out of the per-message path.
use super::normalize::unavailable;
use crate::model::{Market, Selector};
use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::OnceLock;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct Series {
    pub alias: String,
    pub id: String,
    pub series_slug: String,
    pub seconds: i64,
}

#[derive(Deserialize)]
pub(super) struct Crypto {
    pub series: Vec<Series>,
}
#[derive(Deserialize)]
pub(super) struct Sports {
    pub selectors: Vec<Selector>,
}

pub(super) fn crypto() -> &'static [Series] {
    static PRESETS: OnceLock<Crypto> = OnceLock::new();
    &PRESETS
        .get_or_init(|| {
            toml::from_str(include_str!("../../presets/crypto.toml")).expect("built-in series")
        })
        .series
}
pub(super) fn sports() -> &'static [Selector] {
    static PRESETS: OnceLock<Sports> = OnceLock::new();
    &PRESETS
        .get_or_init(|| {
            toml::from_str(include_str!("../../presets/sports.toml")).expect("built-in sports")
        })
        .selectors
}

pub(super) fn series(name: &str) -> Option<&'static Series> {
    crypto()
        .iter()
        .find(|s| s.alias == name || s.series_slug == name || s.id == name)
}

/// Resolve named presets before starting any requests. Ambiguous configurations
/// fail explicitly rather than accidentally querying the entire catalog.
pub(super) fn resolve(input: &Selector, custom: &[Selector]) -> Result<Selector> {
    let mut s = input.clone();
    if s.name.is_empty() {
        s.name = format!("{}:{}", s.selector, s.value);
    }
    match s.selector.as_str() {
        "type" | "custom" => {
            let local = custom.iter().find(|p| p.name == s.value);
            if let Some(rule) = local.or_else(|| sports().iter().find(|p| p.name == s.value)) {
                for text in [&rule.sport, &rule.tag_slug, &rule.series_slug]
                    .into_iter()
                    .flatten()
                {
                    ensure!(!text.trim().is_empty(), "empty scope in type {}", s.value)
                }
                s.sport = s.sport.or_else(|| rule.sport.clone());
                s.tag_slug = s.tag_slug.or_else(|| rule.tag_slug.clone());
                s.series_slug = s.series_slug.or_else(|| rule.series_slug.clone());
                s.title_contains = s.title_contains.or_else(|| rule.title_contains.clone());
                s.slug_prefix = s.slug_prefix.or_else(|| rule.slug_prefix.clone());
                s.start_before_seconds = s.start_before_seconds.or(rule.start_before_seconds);
                if s.schedule.is_empty() {
                    s.schedule = rule.schedule.clone();
                }
                if s.market_types.is_empty() {
                    s.market_types = rule.market_types.clone();
                }
            } else if series(&s.value).is_some() {
                s.series_slug = Some(s.value.clone());
            } else {
                bail!("unknown market type '{}'. See list types", s.value);
            }
        }
        "series" => s.series_slug = Some(s.value.clone()),
        "tag" => s.tag_slug = Some(s.value.clone()),
        "event" | "market" | "all" => {}
        other => bail!("unknown selector '{other}'"),
    }
    if s.selector != "all" {
        ensure!(
            !s.value.trim().is_empty(),
            "missing target for {}",
            s.selector
        );
    }
    if s.selector == "event" || s.selector == "market" {
        ensure!(
            s.value
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'_'),
            "invalid {} slug",
            s.selector
        );
        ensure!(
            s.sport.is_none() && s.series_slug.is_none(),
            "use a named type to scope a directory by sport or series"
        );
    }
    if matches!(s.selector.as_str(), "custom" | "type") {
        ensure!(
            s.series_slug.is_some()
                || s.tag_slug.is_some()
                || s.sport.is_some()
                || s.title_contains.as_deref().is_some_and(|v| !v.is_empty())
                || s.slug_prefix.as_deref().is_some_and(|v| !v.is_empty())
                || !s.market_types.is_empty(),
            "custom type needs at least one filter"
        );
    }
    ensure!(
        matches!(
            s.schedule.as_str(),
            "" | "current-next" | "immediate" | "all"
        ),
        "unknown schedule {}",
        s.schedule
    );
    if s.schedule == "current-next" {
        ensure!(
            s.series_slug.as_deref().and_then(series).is_some(),
            "current-next requires a known short-period series"
        )
    }
    if !matches!(s.schedule.as_str(), "all" | "immediate")
        && s.series_slug.as_deref().and_then(series).is_some()
    {
        ensure!(
            s.sport.is_none(),
            "crypto rolling windows cannot use a sports league"
        );
    }
    if s.sport.is_some()
        && s.schedule != "immediate"
        && s.schedule != "all"
        && !matches!(s.selector.as_str(), "market" | "event")
    {
        s.start_before_seconds.get_or_insert(3600);
    }
    s.title_contains = s.title_contains.map(|t| t.to_lowercase());
    s.market_types.sort_unstable();
    s.market_types.dedup();
    Ok(s)
}

fn matches_filter(s: &Selector, m: &Market) -> bool {
    // Some scopes are resolved using an exact endpoint or by another tag.
    // In those cases Gamma does not receive the additional tag predicate.
    if let Some(tag) = &s.tag_slug
        && (s.sport.is_some()
            || matches!(s.selector.as_str(), "market" | "event")
            || s.series_slug.as_deref().and_then(series).is_some())
        && !m.tags.contains(tag)
    {
        return false;
    }
    if !s.market_types.is_empty()
        && !m
            .sports_market_type
            .as_ref()
            .is_some_and(|t| s.market_types.contains(t))
    {
        return false;
    }
    if s.slug_prefix
        .as_ref()
        .is_some_and(|p| !m.slug.starts_with(p))
    {
        return false;
    }
    if let Some(title) = &s.title_contains
        && !m.question.to_lowercase().contains(title)
        && !m.extra["event_titles"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|v| v.as_str().is_some_and(|s| s.to_lowercase().contains(title)))
    {
        return false;
    }
    true
}

pub(super) fn apply(s: &Selector, m: &Market, now: i64, result: &mut BTreeMap<String, Market>) {
    if !matches_filter(s, m) {
        return;
    }
    let reason = if let Some(why) = unavailable(m) {
        Some(why)
    } else if let Some(before) = s.start_before_seconds {
        let start = m
            .game_start_ms
            .or_else(|| s.sport.is_none().then_some(m.start_ms).flatten());
        let until = now.saturating_add(
            i64::try_from(before)
                .unwrap_or(i64::MAX)
                .saturating_mul(1000),
        );
        start.is_some_and(|t| t > until).then_some("scheduled")
    } else {
        None
    };
    let selected = reason.is_none();
    let reason = reason.unwrap_or(if s.sport.is_some() && m.game_start_ms.is_none() {
        "game_start_unknown"
    } else {
        ""
    });
    match result.entry(m.id.clone()) {
        Entry::Vacant(v) => {
            let mut entry = m.clone();
            entry.selected = selected;
            entry.reason = reason.to_string();
            entry.sources.push(s.name.clone());
            v.insert(entry);
        }
        Entry::Occupied(mut o) => {
            let old = o.get_mut();
            if old.condition_id != m.condition_id || old.outcomes != m.outcomes {
                old.selected = false;
                old.reason = "conflicting_mapping".to_owned();
            } else if old.reason != "conflicting_mapping" {
                old.closed |= m.closed;
                old.archived |= m.archived;
                if old.closed || old.archived {
                    old.selected = false;
                    old.reason = if old.closed { "closed" } else { "archived" }.into();
                } else if !old.selected && selected {
                    let prior = std::mem::take(&mut old.sources);
                    *old = m.clone();
                    old.sources = prior;
                    old.selected = true;
                    old.reason = reason.to_string();
                }
            }
            if !old.sources.contains(&s.name) {
                old.sources.push(s.name.clone())
            }
        }
    }
}
