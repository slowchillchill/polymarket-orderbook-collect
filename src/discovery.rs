//! Directory discovery. Only complete pages replace an existing subscription scope.
//! Network retries are owned exclusively by the transport.
mod normalize;
mod rules;

use crate::model::{Market, Selector};
use crate::network::{HttpStatus, NetworkTransport};
use anyhow::{Context, Result, anyhow, bail, ensure};
use chrono::Utc;
use futures_util::{StreamExt, stream};
use normalize::{market, text};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Duration;
use tokio::time::Instant;

const DIRECTORY_TTL: Duration = Duration::from_secs(6 * 3600);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
enum Request {
    Exact {
        kind: &'static str,
        slug: String,
    },
    Rolling {
        slug: String,
        series_slug: String,
    },
    Pages {
        kind: &'static str,
        params: Vec<(String, String)>,
    },
}

#[derive(Debug)]
struct CursorRejected(usize);

impl std::fmt::Display for CursorRejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "cursor rejected on page {}", self.0)
    }
}

struct Cache<T> {
    fetched: Instant,
    value: T,
}

pub struct Discovery {
    transport: NetworkTransport,
    base: String,
    selectors: Vec<Selector>,
    custom: Vec<Selector>,
    exact_ttl: Duration,
    poll: Duration,
    directory: HashMap<String, Cache<Value>>,
    catalog: HashMap<Request, Cache<Vec<Market>>>,
    permanent: HashMap<Request, u16>,
    cursor_failures: HashMap<Request, Instant>,
    warnings: Vec<String>,
    force: bool,
}

impl Discovery {
    pub fn new(
        transport: NetworkTransport,
        selectors: Vec<Selector>,
        custom: Vec<Selector>,
        metadata_cache_seconds: u64,
    ) -> Self {
        Self {
            transport,
            selectors,
            custom,
            base: "https://gamma-api.polymarket.com".into(),
            exact_ttl: Duration::from_secs(metadata_cache_seconds),
            poll: Duration::from_secs(60),
            directory: HashMap::new(),
            catalog: HashMap::new(),
            permanent: HashMap::new(),
            cursor_failures: HashMap::new(),
            warnings: vec![],
            force: false,
        }
    }

    pub fn with_base_url(mut self, base: &str) -> Self {
        self.base = base.trim_end_matches('/').into();
        self.directory.clear();
        self.catalog.clear();
        self.permanent.clear();
        self.cursor_failures.clear();
        self
    }
    pub fn set_refresh_seconds(&mut self, seconds: u64) {
        self.poll = Duration::from_secs(seconds);
    }
    pub fn invalidate(&mut self) {
        self.force = true;
    }
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }

    pub async fn search(&mut self, q: &str) -> Result<Value> {
        ensure!(!q.trim().is_empty(), "missing search text");
        self.transport
            .get(
                &format!("{}/public-search", self.base),
                &[("q".into(), q.to_owned())],
            )
            .await
    }

    pub async fn list(&mut self, what: &str) -> Result<Value> {
        match what {
            "types" | "presets" => {
                Ok(json!({"crypto":rules::crypto(),"sports":rules::sports(),"custom":self.custom}))
            }
            "series" | "tags" | "sports" => {
                self.transport
                    .get(&format!("{}/{what}", self.base), &[])
                    .await
            }
            "markets" | "events" => {
                self.transport
                    .get(
                        &format!("{}/{what}/keyset", self.base),
                        &[
                            ("closed".into(), "false".into()),
                            ("limit".into(), "50".into()),
                        ],
                    )
                    .await
            }
            _ => bail!("expected types, tags, sports, series, events or markets"),
        }
    }

    async fn directory(&mut self, key: &str, params: &[(String, String)]) -> Result<&Value> {
        let cache_key = format!("{key}:{params:?}");
        if self
            .directory
            .get(&cache_key)
            .is_none_or(|entry| entry.fetched.elapsed() >= DIRECTORY_TTL)
        {
            let response = self
                .transport
                .get(&format!("{}/{key}", self.base), params)
                .await;
            match response {
                Ok(value) => {
                    // /series can include full event histories. Only cache the
                    // identifier needed to resolve this slug.
                    let value = if key == "series" {
                        Value::Array(
                            value
                                .as_array()
                                .into_iter()
                                .flatten()
                                .map(|v| {
                                    json!({
                                        "slug":v["slug"],"id":v["id"]
                                    })
                                })
                                .collect(),
                        )
                    } else {
                        value
                    };
                    self.directory.insert(
                        cache_key.clone(),
                        Cache {
                            fetched: Instant::now(),
                            value,
                        },
                    );
                }
                Err(e) if self.directory.contains_key(&cache_key) => {
                    self.warnings
                        .push(format!("using cached {key} directory: {e:#}"));
                }
                Err(e) => return Err(e),
            }
        }
        Ok(&self.directory[&cache_key].value)
    }

    async fn series_id(&mut self, slug: &str) -> Result<String> {
        ensure!(!slug.is_empty(), "empty series");
        if slug.bytes().all(|b| b.is_ascii_digit()) {
            return Ok(slug.to_owned());
        }
        let actual = rules::series(slug).map_or(slug, |s| &s.series_slug);
        self.directory("series", &[("slug".into(), actual.to_owned())])
            .await?
            .as_array()
            .into_iter()
            .flatten()
            .find(|v| v["slug"] == actual)
            .and_then(|v| text(&v["id"]))
            .with_context(|| format!("series not found: {actual}"))
    }

    async fn plan(&mut self, s: &Selector, now_s: i64) -> Result<Vec<Request>> {
        if matches!(s.selector.as_str(), "market" | "event") {
            return Ok(vec![Request::Exact {
                kind: if s.selector == "market" {
                    "markets"
                } else {
                    "events"
                },
                slug: s.value.clone(),
            }]);
        }

        let mut params = vec![("closed".into(), "false".into())];
        let mut kind = "markets";
        if let Some(series_name) = s.series_slug.as_deref() {
            if let Some(alias) = rules::series(series_name)
                && !matches!(s.schedule.as_str(), "all" | "immediate")
            {
                let start = now_s.div_euclid(alias.seconds) * alias.seconds;
                return Ok([start, start + alias.seconds]
                    .into_iter()
                    .map(|t| Request::Rolling {
                        slug: format!("{}-{t}", alias.alias),
                        series_slug: alias.series_slug.clone(),
                    })
                    .collect());
            }
            kind = "events";
            params.push(("series_id".into(), self.series_id(series_name).await?));
        }
        if let Some(sport) = &s.sport {
            let meta = self
                .directory("sports", &[])
                .await?
                .as_array()
                .into_iter()
                .flatten()
                .find(|v| {
                    v["sport"]
                        .as_str()
                        .is_some_and(|x| x.eq_ignore_ascii_case(sport))
                })
                .with_context(|| format!("unknown sport '{sport}'"))?;
            if let Some(id) = text(&meta["primaryTagId"]) {
                params.push(("tag_id".into(), id));
            } else {
                let id = text(&meta["series"])
                    .with_context(|| format!("missing league identifier: {sport}"))?;
                if let Some((_, existing)) = params.iter().find(|(key, _)| key == "series_id") {
                    ensure!(existing == &id, "sport and series differ");
                } else {
                    params.push(("series_id".into(), id));
                }
                kind = "events";
            }
        }
        if let Some(tag) = &s.tag_slug {
            kind = "events";
            if s.sport.is_none() {
                params.push(("tag_slug".into(), tag.clone()));
            }
        }
        if kind == "markets" {
            for ty in &s.market_types {
                params.push(("sports_market_types".into(), ty.clone()))
            }
        }
        Ok(vec![Request::Pages { kind, params }])
    }

    pub async fn refresh(&mut self) -> Result<Vec<Market>> {
        self.refresh_at(Utc::now().timestamp_millis()).await
    }

    /// The explicit time permits deterministic testing at window boundaries.
    pub async fn refresh_at(&mut self, now_ms: i64) -> Result<Vec<Market>> {
        self.warnings.clear();
        let rules = self
            .selectors
            .iter()
            .map(|s| rules::resolve(s, &self.custom))
            .collect::<Result<Vec<_>>>()?;
        ensure!(!rules.is_empty(), "at least one selector is required");
        let mut groups = BTreeMap::<Request, Vec<&Selector>>::new();
        for rule in &rules {
            match self.plan(rule, now_ms.div_euclid(1000)).await {
                Ok(plan) => {
                    for request in plan {
                        groups.entry(request).or_default().push(rule)
                    }
                }
                Err(error) => {
                    if rules.len() == 1 {
                        return Err(error);
                    }
                    self.warnings.push(format!("{}: {error:#}", rule.name));
                }
            }
        }
        let force = std::mem::take(&mut self.force);
        self.permanent.retain(|req, _| groups.contains_key(req));
        // A rejected cursor delays even forced refreshes. Expire the delay
        // independently of the last successful catalog fetch.
        self.cursor_failures
            .retain(|req, at| at.elapsed() < self.poll && groups.contains_key(req));
        for (key, status) in &self.permanent {
            if groups.len() == 1 {
                return Err(HttpStatus(*status).into());
            }
            let labels = groups[key]
                .iter()
                .map(|s| s.name.as_str())
                .collect::<Vec<_>>()
                .join(",");
            self.warnings
                .push(format!("{labels}: HTTP {status}, selector disabled"));
        }
        let pending = groups
            .keys()
            .filter(|req| !self.permanent.contains_key(*req))
            .filter(|req| !self.cursor_failures.contains_key(*req))
            .filter(|req| {
                force
                    || !self.catalog.get(*req).is_some_and(|entry| {
                        let ttl = match req {
                            Request::Pages { .. } => self.poll,
                            Request::Exact { .. } => self.exact_ttl,
                            Request::Rolling { .. }
                                if entry
                                    .value
                                    .iter()
                                    .any(|m| normalize::unavailable(m).is_none()) =>
                            {
                                self.exact_ttl
                            }
                            Request::Rolling { .. } => Duration::from_secs(10),
                        };
                        entry.fetched.elapsed() < ttl
                    })
            })
            .cloned()
            .collect::<Vec<_>>();
        let (transport, base) = (&self.transport, &self.base);
        let mut calls = stream::iter(pending)
            .map(|req| async move {
                let loaded = req.load(transport, base).await;
                (req, loaded)
            })
            .buffer_unordered(4);
        let mut last_error = None;
        while let Some((req, loaded)) = calls.next().await {
            match loaded {
                Ok(value) => {
                    self.catalog.insert(
                        req,
                        Cache {
                            fetched: Instant::now(),
                            value,
                        },
                    );
                }
                Err(e) => {
                    let labels = groups[&req]
                        .iter()
                        .map(|s| s.name.as_str())
                        .collect::<Vec<_>>()
                        .join(",");
                    if e.is::<CursorRejected>() {
                        let state = if self.catalog.contains_key(&req) {
                            "keeping previous directory"
                        } else {
                            "no complete directory"
                        };
                        self.cursor_failures.insert(req, Instant::now());
                        let error = e.context(format!(
                            "{labels}: {state}, next refresh allowed in {}s",
                            self.poll.as_secs()
                        ));
                        self.warnings.push(format!("{error:#}"));
                        last_error = Some(error);
                        continue;
                    }
                    if let Some(HttpStatus(code @ (400 | 401 | 403 | 404))) =
                        e.downcast_ref::<HttpStatus>()
                    {
                        self.permanent.insert(req, *code);
                    }
                    self.warnings.push(format!("{labels}: {e:#}"));
                    last_error = Some(e);
                }
            }
        }
        drop(calls);
        self.catalog.retain(|req, _| groups.contains_key(req));
        if self.catalog.is_empty() {
            return Err(last_error
                .unwrap_or_else(|| anyhow!("no discovery results: {}", self.warnings.join(", "))));
        }
        let mut union = BTreeMap::new();
        for (req, selectors) in groups {
            if let Some(items) = self.catalog.get(&req) {
                for m in &items.value {
                    for s in &selectors {
                        rules::apply(s, m, now_ms, &mut union);
                    }
                }
            }
        }
        Ok(union.into_values().collect())
    }
}

impl Request {
    async fn load(&self, transport: &NetworkTransport, base: &str) -> Result<Vec<Market>> {
        match self {
            Self::Exact { kind, slug } => {
                let data = transport
                    .get(&format!("{base}/{kind}/slug/{slug}"), &[])
                    .await?;
                ensure!(
                    data["slug"] == slug.as_str(),
                    "unexpected {kind} slug for {slug}"
                );
                if *kind == "markets" {
                    Ok(vec![
                        market(&data, None).context("market is missing its identity")?,
                    ])
                } else {
                    let mut result = vec![];
                    expand(&data, &mut result)?;
                    Ok(result)
                }
            }
            Self::Rolling { slug, series_slug } => {
                let data = match transport
                    .get(&format!("{base}/events/slug/{slug}"), &[])
                    .await
                {
                    Err(error)
                        if error
                            .downcast_ref::<HttpStatus>()
                            .is_some_and(|status| status.0 == 404) =>
                    {
                        return Ok(vec![]);
                    }
                    res => res?,
                };
                ensure!(
                    data["slug"] == slug.as_str(),
                    "unexpected rolling event for {slug}"
                );
                let series_known = data["seriesSlug"] == series_slug.as_str()
                    || data["series"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|item| item["slug"] == series_slug.as_str());
                ensure!(
                    series_known,
                    "{slug} is not identified as part of {series_slug}"
                );
                let mut result = vec![];
                expand(&data, &mut result)?;
                result.retain(|m| m.slug == *slug);
                ensure!(!result.is_empty(), "missing rolling market {slug}");
                Ok(result)
            }
            Self::Pages { kind, params } => {
                let mut results = Vec::new();
                let endpoint = format!("{base}/{kind}/keyset");
                let mut params = params.clone();
                // An event can contain hundreds of markets. Use smaller event pages.
                params.push((
                    "limit".into(),
                    if *kind == "events" { "20" } else { "100" }.into(),
                ));
                let fixed = params.len();
                let mut seen = HashSet::new();
                loop {
                    let page = match transport.get(&endpoint, &params).await {
                        Err(e)
                            if params.len() > fixed
                                && matches!(
                                    e.downcast_ref::<HttpStatus>(),
                                    Some(HttpStatus(400))
                                ) =>
                        {
                            return Err(e.context(CursorRejected(seen.len() + 1)));
                        }
                        result => result?,
                    };
                    let entries = page[*kind]
                        .as_array()
                        .with_context(|| format!("invalid {kind} directory response"))?;
                    if *kind == "events" {
                        for event in entries {
                            expand(event, &mut results)?;
                        }
                    } else {
                        results.extend(entries.iter().filter_map(|entry| market(entry, None)));
                    }
                    let Some(cursor) =
                        text(&page["next_cursor"]).or_else(|| text(&page["nextCursor"]))
                    else {
                        break;
                    };
                    if cursor == "LTE=" {
                        break;
                    }
                    ensure!(seen.insert(cursor.clone()), "cyclic {kind} page cursor");
                    params.truncate(fixed);
                    params.push(("after_cursor".into(), cursor));
                }
                Ok(results)
            }
        }
    }
}

fn expand(event: &Value, result: &mut Vec<Market>) -> Result<()> {
    let children = event["markets"]
        .as_array()
        .context("event has no market list")?;
    result.extend(children.iter().filter_map(|row| market(row, Some(event))));
    Ok(())
}
