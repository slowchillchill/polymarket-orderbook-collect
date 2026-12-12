# Architecture

The library exposes discovery, transport, decoding, storage and orchestration.
The binary loads configuration, handles argument precedence and launches a
single job. A job owns a dataset lock and one blocking writer thread.

```text
Selector definitions -> Gamma discovery -> eligible markets
                                                |
                                        stable assignment
                                                |
                                    watch channel per worker
                                                |
                                      Market WebSocket
                                                |
                                  bounded notices + permits
                                                |
                                coverage and timing counters
                                                |
                                      bounded writer queue
                                                |
                                  Arrow batches -> Parquet
                                                |
                                 published-file SQLite index
```

**Discovery** associates market IDs with outcomes and assets. It periodically
reconciles JSON responses from Gamma, merges matching selectors and rejects
conflicting mappings. A full page set is applied together. A recurring slug
is a candidate until the directory confirms its membership.

**Subscriptions** are grouped by market. Previous assignments take priority,
then the first connection with room. Workers receive the latest desired set
through watch channels, subscribe additions before removing expired targets,
and remain idle for empty groups. Connections are independent. A reconnect
does not restart unrelated streams.

**Decoding** preserves a received frame's order and original array positions.
The official Rust SDK supplies subscription requests and numeric identifiers.
The application owns transport, status, parsing and error isolation. The
decoder consumes a JSON value by ownership. It routes numeric asset IDs and
checks the associated condition. Extra fields stay with their event. Unknown
message types count as errors and do not terminate the stream.

**Batching** counts rows, estimated bytes and elapsed time. A frame holds its
permits until the writer consumes it. When saturated, the bounded writer queue
can delay the coordinator. Stream readers have a separate bounded handoff and
timeout. Recording a gap is preferable to pretending a dropped interval can
be reconstructed. The byte estimate includes a margin for allocated objects
but cannot cap the program's overall memory usage.

**Persistence** stores market and outcome versions separately from events.
The writer registers pending files, publishes finished segments, then updates
the index. See [storage](storage.md) for durability details. No per-event
SQL transaction or historical integrity sweep is required.

## Library sketch

Create a NetworkTransport from your NetworkConfig, then build Discovery with
your selectors. Call refresh to preview the catalog. Pass the same discovery
instance, a clone of the transport, and the initial catalog to a Job for
long-running capture. For offline processing, use storage::verify_scope
or storage::export. See the CLI for a complete example. The lower-level
benchmark example shows how to process controlled incoming messages without
any external connection.
