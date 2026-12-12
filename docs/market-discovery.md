# Choosing markets

Use `preview` to inspect a selection before opening any order book connections.
For example, compare a sports tag with a specific kind of bet.

```sh
pm-collect list types
pm-collect preview type nba-moneyline
pm-collect preview tag nba
```

An NBA tag can contain season awards, championship predictions and games.
The moneyline preset selects full-game winner markets. A single game event
may also contain hundreds of spreads, totals and player props. Each market
has its own order book assets and trading status.

| Command | Selection |
| --- | --- |
| `pm-collect market SLUG` | One market with that exact slug |
| `pm-collect event SLUG` | Child markets of that event |
| `pm-collect series SLUG_OR_ID` | A recurring series, including current and next windows for known short periods |
| `pm-collect type NAME` | A built-in or configured selection rule |
| `pm-collect tag SLUG` | Events with that tag and their child markets |
| `pm-collect preview all` | The open market directory, which can require many pages |

A market and its parent event can share a slug. Use `market` for just the
named child, even when both exist. A missing exact slug gives an error.
The collector never expands a missing market into an entire event. A closed
market can still have metadata and locally recorded history. Discovery cannot
recover quotes from before recording began.

## Rolling windows

```sh
pm-collect preview series btc-updown-5m
pm-collect preview series btc-up-or-down-5m
pm-collect preview series 10684
```

These forms select the same series. The four aliases in
[crypto.toml](../presets/crypto.toml) map human-readable names to official
series slugs and periods. The collector derives two candidate event slugs
from UTC time. It accepts a candidate only when Gamma identifies the expected
event, series and matching child market. Keep the host clock synchronized.

A future slug that Gamma has not published yet is checked again on a later
discovery cycle. The current market continues recording. At a boundary the
next market becomes current and the oldest window leaves that selection.
Another active selector can still keep that market subscribed.

For other series, a name is resolved to its official series ID. The collector
pages through events in the series and inspects each child market. Set
`schedule = "immediate"` on a short-period series to use that full open
directory instead of two windows. Preview the expected size first.

## Custom rules

Define named rules under `[[selectors]]` and run them through `[[collectors]]`
in the same TOML configuration.

```toml
[[selectors]]
name = "nba-main"
sport = "nba"
market_types = ["moneyline", "spreads", "totals"]

[[selectors]]
name = "highs"
tag_slug = "weather"
title_contains = "highest temperature"

[[collectors]]
name = "basketball"
selector = "type"
value = "nba-main"
start_before_seconds = 3600

[[collectors]]
name = "daily-highs"
selector = "type"
value = "highs"
```

The sports directory resolves league metadata. The presets in
[sports.toml](../presets/sports.toml) use the returned league tag or series
and the market's sports type. Sports types start one hour before game time
by default. A missing game time allows early recording and produces
`game_start_unknown`. Explicit market and event selectors start immediately
unless a lead time is set. Game start and market listing time are distinct.

Use a structured selector such as `tag_slug`, `sport` or `series_slug` to limit
directory traffic. A text-only rule may scan every open market.
`title_contains` is a case-insensitive substring of the market question or
event title. `slug_prefix` matches the beginning of the market slug. An entry
must match all specified filters. Any of the values in `market_types` can
match. The collector merges selections by Gamma market ID and records the
matching collector names in `sources`. Whole markets are admitted under the
configured asset and connection limits.

## Refresh and failure handling

The [Gamma events](https://docs.polymarket.com/api-reference/events/list-events-keyset-pagination)
and [markets](https://docs.polymarket.com/api-reference/markets/list-markets-keyset-pagination)
directories use cursor pagination. Only a completed page sequence replaces
the previous result. A failed page leaves the last complete scope available
and produces a warning. Requests shared by rules are fetched once per refresh.

If a request carrying `after_cursor` returns HTTP 400, the collector drops
the partial result and waits one `discovery.refresh_seconds` interval for
that scope. Refresh hints cannot shorten this wait. The next eligible
refresh starts at page one. Other scopes continue to update, and scheduling
still uses the last complete result for the affected scope. If no scope has
a complete result at startup, both collection and preview report an error.
HTTP 400 on the first page remains a permanent error.

Directory identifiers are cached for six hours. By default, open directory
queries refresh every minute and known exact targets every five minutes.
Scheduling is evaluated against the current time even if the response is
cached. A configured selector with a permanent HTTP error must be corrected
and the process restarted. `acceptingOrders=false` alone does not establish
that a market has closed. The resulting asset list describes intended
subscriptions. Only a received order book snapshot establishes a baseline
for replay.
