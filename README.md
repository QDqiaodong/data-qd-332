# Latency buckets with diagnostic exemplars

`Collector.record` increments a latency bucket and stores the trace detail in one SQLite transaction. `histogram()` publishes nonempty buckets with the ID of the slowest observed trace in each. Equal latencies keep the first exemplar. The caller can use `trace(id)` to retrieve the persisted detail. Conflicting detail at an existing trace ID rejects the entire observation.

Use one increasing layout of inclusive integer bounds plus an overflow bucket. Choose one shared unit such as milliseconds. The collector retains all accepted trace details. Repeated observations count separately, including observations with the same trace ID.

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
