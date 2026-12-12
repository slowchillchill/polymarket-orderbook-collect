# Migration decisions

The first release uses an independent Rust package. It retains public protocol
types, message order and safe publication principles. The earlier training
collector remains a separate program with its own data contract.

| Earlier engineering constraint | Decision in this project |
|---|---|
| A single fixed-duration BTC series with Up and Down labels | Configurable selectors and outcome mappings. Rolling logic belongs to a preset |
| Shared feed synchronization, cross-source tickets and barriers | A bounded ingress budget and one ordered writer |
| Underlying price feeds, price anchors and website lookups | Omitted |
| Training, paper trading, execution and settlement-evidence arbitration | Omitted |
| Discovery and anchor scheduling inside the message loop | Independent catalog scheduler |
| Repeated string conversions and validation of a projected message | Keep decimal text and route with native IDs once at decode |
| Nested transport retry loops | A directory retry policy and independent per-connection reconnect timers |
| Per-row Arrow batch construction | Slice a batch at UTC hour boundaries |
| Reopening sealed files to hash their entire contents | No mandatory checksum. Inspect files offline with verify |
| Rewriting the whole manifest per segment | Index a new file once and generate day summaries separately |
| Reading all historical orders and recalculating hashes on startup | Recover pending publications and the current selection |
| Patched trading SDK | Public Rust SDK types and an explicit proxy-compatible transport |

Keep checks for target identity, required data, capacity, first book, ordering
within a connection lifetime, queue loss, TLS certificate validation and safe
publication. Identical market observations can be real separate messages.
Deduplicate subscriptions, not observations.

The archive schema is new. It is not a drop-in replacement for an earlier
training dataset. No conversion or migration of production data is performed.
