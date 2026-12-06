"""Publish latency buckets with retained diagnostic examples."""
import bisect
import json
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass


@dataclass(frozen=True)
class Bucket:
    index: int
    count: int
    trace: str
    latency: int


class Collector:
    def __init__(self, path, limits):
        self.path = path
        self.limits = tuple(limits)
        if (not self.limits or any(type(n) is not int or not 0 <= n < 2**63 for n in self.limits)
                or tuple(sorted(set(self.limits))) != self.limits):
            raise ValueError('expected strictly increasing nonnegative bounds')
        with self._db(True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS layout (id INTEGER PRIMARY KEY CHECK(id=1), bounds TEXT NOT NULL)')
            encoded = json.dumps(self.limits)
            db.execute('INSERT OR IGNORE INTO layout VALUES (1,?)', (encoded,))
            if db.execute('SELECT bounds FROM layout').fetchone() != (encoded,):
                raise ValueError('layout differs from stored collector')
            db.execute('CREATE TABLE IF NOT EXISTS samples (bucket INTEGER PRIMARY KEY, count INTEGER, '
                       'trace TEXT NOT NULL, latency INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS traces (id TEXT PRIMARY KEY, detail TEXT NOT NULL)')

    @contextmanager
    def _db(self, write=False):
        with closing(sqlite3.connect(self.path, timeout=3)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    def record(self, latency, trace, detail):
        if (type(latency) is not int or not 0 <= latency < 2**63 or not isinstance(trace, str) or not trace
                or not isinstance(detail, str) or len(detail) > 4096):
            raise ValueError('expected a latency, trace ID and bounded diagnostic detail')
        bucket = bisect.bisect_left(self.limits, latency)
        with self._db(True) as db:
            previous = db.execute('SELECT detail FROM traces WHERE id=?', (trace,)).fetchone()
            if previous is not None and previous[0] != detail:
                raise ValueError('trace identity already has different detail')
            db.execute('INSERT OR IGNORE INTO traces VALUES (?,?)', (trace, detail))
            db.execute('INSERT INTO samples VALUES (?,1,?,?) ON CONFLICT(bucket) DO UPDATE SET count=count+1',
                       (bucket, trace, latency))
            db.execute('UPDATE samples SET trace=?,latency=? WHERE bucket=? AND latency<?',
                       (trace, latency, bucket, latency))

    def histogram(self):
        with self._db() as db:
            return tuple(Bucket(*row) for row in db.execute('SELECT bucket,count,trace,latency FROM samples ORDER BY bucket'))

    def trace(self, identity):
        with self._db() as db:
            row = db.execute('SELECT detail FROM traces WHERE id=?', (identity,)).fetchone()
            return row[0] if row is not None else None
