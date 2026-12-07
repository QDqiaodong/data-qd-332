# Latency buckets with diagnostic exemplars

`Collector.record` increments a latency bucket and stores the trace detail in one SQLite transaction. `histogram()` publishes nonempty buckets with the ID of the slowest observed trace in each. Equal latencies keep the first exemplar. The caller can use `trace(id)` to retrieve the persisted detail. Conflicting detail at an existing trace ID rejects the entire observation.

Use one increasing layout of inclusive integer bounds plus an overflow bucket. Choose one shared unit such as milliseconds. The collector retains all accepted trace details. Repeated observations count separately, including observations with the same trace ID.

## Export facets

`Exporter(collector, source)` opens durable, resumable facets of the cumulative bucket counts. Each library uses one fixed, nonempty `source` string.

- `open(round)` takes a consistent snapshot of every bucket (zeroes included). Round numbers start at 1 and increase consecutively; at most two unacknowledged rounds are retained. Reopening an open, unacknowledged round keeps its original facet.
- `page(round, offset, limit)` returns `(source, round, limits, offset, counts)` paged by bucket number. `offset` is a valid bucket, `limit` is 1–256, and the last page may be short. The final bucket is the overflow bucket.
- `ack(round)` releases a delivered facet in order; a repeated acknowledgement is a no-op.
- Unopened or already acknowledged rounds are unreadable. Skipping a round, reopening an acknowledged round, exceeding the two-round retention, acknowledging an unopened round, out-of-order acknowledgement, or any illegal argument raises `ValueError`.

Facets are stored in the collector database, so an exporter process can exit and another process can resume paging. The database runs in WAL mode and facets are built in short transactions; paging or waiting on a slow receiver never blocks `record` in another process. The retained export state grows linearly with the number of buckets and is independent of how many further `record` calls happen. A source has at most 16384 buckets, and reading one page touches only the counts on that page through an indexed range scan.

## Rollup SLO verdicts

`Rollup(sources, threshold, percent)` takes one to eight source names mapped to their `limits`, a threshold in `[0, 2**63-1]`, and a percent in `[0, 100]`. Booleans are not accepted where integers are required.

`accept(page)` stages only the next unpublished round and the one after it, merging pages out of order and tolerating overlaps per source, round and bucket. Pages for published rounds are ignored; unconfigured sources, layout mismatches, out-of-range pages, negative counts, conflicting counts at one position, empty pages, pages longer than 256, and rounds beyond the two-round window raise `ValueError` without leaving partial data.

`advance()` processes only the next round and returns `None` (leaving `latest()` unchanged) until every source has supplied every bucket. Round 1 is a baseline and returns `(1, 'baseline', 0, 0, 0)`. Later rounds difference cumulative counts per source and bucket; a decrease raises `ValueError`, clears that round's staging so it can be retransmitted, and leaves the previous result intact.

The new-observation count is bounded with the buckets' integer intervals. A bucket entirely above the threshold contributes to both bounds; a bucket straddling the threshold contributes only to the upper bound, tightened by the pigeonhole argument that observations beyond the integer slots at or below the threshold must be strictly above it. `advance()` returns `(round, status, total, lower, upper)`: `alert` when the lower-bound ratio strictly exceeds `percent`, `quiet` when the upper-bound ratio is at most `percent`, `unknown` in between, and `empty` when there are no new observations. Sources need not share bucket boundaries.

## Run locally

Python 3.9+ with the standard library. The demo uses synthetic request timings and trace details.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output

```text
buckets=2,1 exemplar=slow detail=retry conflicting_trace=rejected
```
