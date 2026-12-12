# Storage and recovery

Use one writer per local dataset. The filesystem must support advisory file
locks, same-filesystem hard links and directory sync. Keep temporary files on
the same volume as published data. Readers can open finalized files while the
writer continues.

## Batching and publication

A dedicated writer consumes bounded batches. It splits at UTC hour boundaries
and builds an Arrow record batch for each same-hour slice. Under normal load,
many events share a batch and many markets share a file. A small batch can be
expected during shutdown, on low traffic or at a boundary.

Default targets are 8,192 events or 8 MiB of estimated queue payload per batch,
a one-second nonempty flush, and 50,000 rows or 16 MiB per Parquet row group.
The writer seals a data file at a target of 128 MiB, a UTC hour change, 60
seconds of open time or shutdown. These thresholds are checked at batch
boundaries. An individual batch can exceed a target. Raw sidecars roll on
uncompressed input size or time. Zstandard level 1 is the default.

A batch flush transfers rows to the writer. Durability takes effect at file
publication. Each new file has a write intent in `state/registry.sqlite`.
Parquet includes compact recovery metadata in the `pm_collect.file_v1` footer
entry, including row count, time range in milliseconds and referenced IDs.
After close, the writer syncs the file and uses a no-replace hard link to
publish the final name. It removes the temporary link, syncs the parent
directory, then commits the index entries and clears the write intent. This
avoids rereading the entire file. `quality/date=YYYY-MM-DD/manifest.json`
summarizes indexed Parquet files by kind when a UTC day closes or the writer
stops. Raw sidecars have a separate publication boundary.

## Recovery

The writer lock is `state/writer.lock`. On restart the writer reads the
checkpoint and only resolves unfinished write intents. A published Parquet
file missing its index transaction can be registered from its footer. An
unfinished temporary file is isolated with an `.incomplete-*` suffix. A
previously interrupted run can lose data still in memory or in an unsealed
file. Treat the period from the last confirmed data until a new full snapshot
as uncertain. The collector does not infer missing price updates.

If the index is missing or damaged, stop the writer and use
`pm-collect index rebuild ./data`. Rebuild scans finalized Parquet files and
writes a replacement SQLite index. It retains a backup of an existing index
under `state/`. A failed rebuild leaves the existing index in place. Raw
sidecars and temporary files do not define published order book coverage.
Restart discovery to refresh the active subscription set after rebuilding.

## Offline checks and exports

Each check or export takes one read-only snapshot of the SQLite index. It
copies the matching file entries and any required market or pending-file
information, then closes the database before opening Parquet files or writing
output. The list uses memory proportional to the number of matching files.
The writer can commit while the reader scans those immutable files. Run the
command again to include files committed after the snapshot.

- `pm-collect verify ./data` compares indexed file sizes and row counts with
  Parquet metadata and reports recorded gaps and missing initial snapshots.
- `pm-collect verify ./data --deep` also decodes the stored columns, checks
  connection-local ordering and asset bindings, and counts deltas received
  before a snapshot. Unmapped entries are reported separately. A scoped deep
  check of a single market applies nested changes to snapshot levels. Treat
  this as a diagnostic and inspect gap reports before relying on the result.
- A scoped time interval includes the lower bound and excludes the upper bound
  in local receipt time. A scoped check can start midway through an interval
  and report pre-snapshot deltas. Quality and metadata rows provide historical
  context, including observations outside the requested event interval.
- Export selects candidate files through the market index and filters rows by
  the actual market ID and receipt time. The default `orderbook.parquet`
  preserves nested columns. JSONL export writes `orderbook.jsonl`. The output
  also contains `market.json`, `metadata.jsonl` and `quality.jsonl`. An empty
  range reports zero rows without creating a data file. Use an empty output
  directory to avoid overwriting an earlier export.

Verification cannot prove delivery of exchange messages that the client never
observed. A successful check does not establish that all history was captured.
No startup path requires a full historical audit. See [Data format](data-format.md)
for event units and replay rules.
