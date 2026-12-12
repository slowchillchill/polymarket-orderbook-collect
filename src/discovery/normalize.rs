//! Gamma returns JSON-encoded arrays as well as proper JSON arrays. Parse these on
//! catalog changes, never in the order book receive loop.
use crate::model::{Market, Outcome};
use chrono::{DateTime, NaiveDateTime};
use polymarket_client_sdk_v2::types::U256;
use serde_json::{Value, json};

pub(super) fn text(value: &Value) -> Option<String> {
    match value {
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_owned()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}

fn strings(value: &Value) -> Vec<String> {
    match value {
        Value::String(s) => serde_json::from_str::<Vec<String>>(s).unwrap_or_default(),
        Value::Array(a) => a
            .iter()
            .map(text)
            .collect::<Option<_>>()
            .unwrap_or_default(),
        _ => vec![],
    }
}

fn time_ms(value: &Value) -> Option<i64> {
    let s = value.as_str()?;
    if let Ok(ts) = DateTime::parse_from_rfc3339(s) {
        return Some(ts.timestamp_millis());
    }
    // Sports sometimes use a short UTC offset such as +00.
    if let Ok(ts) = DateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f%#z") {
        return Some(ts.timestamp_millis());
    }
    NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S%.f")
        .ok()
        .map(|t| t.and_utc().timestamp_millis())
}

fn outcomes(m: &Value) -> Vec<Outcome> {
    let labels = strings(&m["outcomes"]);
    let tokens = strings(&m["clobTokenIds"]);
    let positions = strings(&m["positionIds"]);
    let (ids, kind) = if !positions.is_empty() && (tokens.is_empty() || m["version"] == "v2") {
        (positions, "position")
    } else {
        (tokens, "token")
    };
    // Never skip an invalid element, which would silently shift outcome assignments.
    if labels.len() != ids.len()
        || labels.iter().any(|l| l.trim().is_empty())
        || ids.iter().enumerate().any(|(i, id)| {
            id.is_empty()
                || (id.len() > 1 && id.starts_with('0'))
                || !id.bytes().all(|b| b.is_ascii_digit())
                || (id.len() >= 78 && id.parse::<U256>().is_err())
                || ids[..i].contains(id)
        })
    {
        return vec![];
    }
    labels
        .into_iter()
        .zip(ids)
        .enumerate()
        .map(|(index, (label, asset_id))| Outcome {
            label,
            asset_id,
            index,
            asset_kind: kind.into(),
        })
        .collect()
}

fn collect_ids<'a>(objects: impl Iterator<Item = &'a Value>, field: &str) -> Vec<String> {
    let mut result = objects
        .filter_map(|item| text(&item[field]))
        .collect::<Vec<_>>();
    result.sort_unstable();
    result.dedup();
    result
}

pub(super) fn market(m: &Value, parent: Option<&Value>) -> Option<Market> {
    let events = || {
        parent
            .into_iter()
            .chain(m["events"].as_array().into_iter().flatten())
    };
    let series = || events().flat_map(|e| e["series"].as_array().into_iter().flatten());
    let tags = events()
        .chain(std::iter::once(m))
        .flat_map(|e| e["tags"].as_array().into_iter().flatten());
    let mut series_slugs = collect_ids(series(), "slug");
    for s in events().filter_map(|e| text(&e["seriesSlug"])) {
        if !series_slugs.contains(&s) {
            series_slugs.push(s)
        }
    }
    series_slugs.sort_unstable();
    let slug = text(&m["slug"])?;
    let result = Market {
        id: text(&m["id"])?,
        slug,
        question: text(&m["question"]).unwrap_or_default(),
        condition_id: text(&m["conditionId"])
            .unwrap_or_default()
            .to_ascii_lowercase(),
        event_ids: collect_ids(events(), "id"),
        series_ids: collect_ids(series(), "id"),
        tags: collect_ids(tags, "slug"),
        sports_market_type: text(&m["sportsMarketType"]),
        start_ms: time_ms(&m["startDate"]),
        end_ms: time_ms(&m["endDate"]),
        game_start_ms: time_ms(&m["gameStartTime"])
            .or_else(|| events().find_map(|e| time_ms(&e["startTime"]))),
        active: m["active"].as_bool().unwrap_or(true),
        closed: m["closed"].as_bool().unwrap_or(false),
        archived: m["archived"].as_bool().unwrap_or(false),
        enable_order_book: m["enableOrderBook"].as_bool().unwrap_or(false),
        accepting_orders: m["acceptingOrders"].as_bool(),
        tick_size: text(&m["orderPriceMinTickSize"]),
        minimum_order_size: text(&m["orderMinSize"]),
        negative_risk: m["negRisk"].as_bool().unwrap_or(false),
        outcomes: outcomes(m),
        extra: json!({
            "version":m["version"],
            "event_slugs":collect_ids(events(),"slug"),
            "event_titles":collect_ids(events(),"title"),
            "series_slugs":series_slugs,
            "resolution":m["umaResolutionStatus"],
            "closed_time":m["closedTime"],
            "outcome_prices_at_close":if m["closed"]==true {&m["outcomePrices"]} else {&Value::Null}
        }),
        ..Market::default()
    };
    Some(result)
}

pub(super) fn unavailable(m: &Market) -> Option<&'static str> {
    if m.closed {
        Some("closed")
    } else if m.archived {
        Some("archived")
    } else if !m.active {
        Some("inactive")
    } else if !m.enable_order_book {
        Some("orderbook_disabled")
    } else if m.condition_id.len() != 66
        || !m.condition_id.starts_with("0x")
        || !m.condition_id[2..].bytes().all(|b| b.is_ascii_hexdigit())
        || m.outcomes.is_empty()
    {
        Some("missing_or_invalid_mapping")
    } else {
        None
    }
}
