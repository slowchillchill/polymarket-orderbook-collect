# Recovery and data quality

A requested subscription is not proof of a usable order book. Each outcome
needs its own initial book and another book after an outage. Quiet markets
are not declared disconnected simply because the bid and ask did not change.

| Incident | Behavior |
|---|---|
| Transient directory failure | Retain the last complete catalog for an unchanged selector |
| WebSocket close or heartbeat timeout | Record a gap and reconnect only that worker |
| Missing initial book | Mark the affected asset after the wait threshold |
| Damaged order book message | Keep decodable events and optional raw text, invalidate the books on that connection |
| Queue timeout | Record the interruption and reconnect |
| Writer failure | Report the error and stop the job |
| Interrupted publication | Recover a completed file or quarantine the unfinished tail on restart |

Repeated connection failures during a single open outage do not create
additional asset intervals. The interval ends at the next clean snapshot. If the
asset is removed or recording stops first, its coverage contains the measured
duration to that point and an unresolved marker. A gap record contains the
connection and affected assets. It is not a list of all missing price levels.

A malformed book update prevents every book in that WebSocket message from
establishing a baseline, even if a book follows the error in the array. An
isolated trade parse error does not invalidate the book. Other connections
continue normally. The collector waits for a clean snapshot per asset without
forcing a reconnect. If a job with targets never receives any usable snapshot,
it exits with an error even if it archived some books.

[Decode gap markers](data-format.md#replaying-a-book) are published with the
regular quality reports and at orderly shutdown. A concurrent reader may see
events before their gap markers. A crash before the report can leave this
information unavailable. For a complete check of published quality reports,
run verification after an orderly stop.

Use the same dataset directory and selection after a restart. The collector
reads pending publication intents and the previous active selection, then
uses the refreshed directory to decide what can be subscribed. It does not
scan all historical order books. Stop the writer before running
`pm-collect index rebuild ./data` if a local index needs reconstruction.
A rebuilt index recovers file mappings. Live subscriptions still require
fresh discovery.

Inspect `pm-collect verify ./data` for published row counts, pending files,
known gaps and outcomes that lack initial snapshots. Use
`pm-collect verify ./data --market SLUG --deep` to replay a single market.
A range that starts midway through a stream can include updates before the
first selected book. Review those counts before using the slice.
