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
        # WAL must be enabled outside a transaction so consistent export reads
        # never block concurrent record() calls in other processes.
        with closing(sqlite3.connect(self.path)) as db:
            db.execute('PRAGMA journal_mode=WAL')
        with self._db(True) as db:
            db.execute('PRAGMA busy_timeout=3000')
            db.execute('CREATE TABLE IF NOT EXISTS layout (id INTEGER PRIMARY KEY CHECK(id=1), bounds TEXT NOT NULL)')
            encoded = json.dumps(self.limits)
            db.execute('INSERT OR IGNORE INTO layout VALUES (1,?)', (encoded,))
            if db.execute('SELECT bounds FROM layout').fetchone() != (encoded,):
                raise ValueError('layout differs from stored collector')
            db.execute('CREATE TABLE IF NOT EXISTS samples (bucket INTEGER PRIMARY KEY, count INTEGER, '
                       'trace TEXT NOT NULL, latency INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS traces (id TEXT PRIMARY KEY, detail TEXT NOT NULL)')
            # Durable export facets: a snapshot of every cumulative bucket taken at
            # one consistent read, readable by other exporter processes and kept
            # across exporter process exits until the round is acknowledged.
            # ready=0 while the per-bucket rows are being (re)built in short
            # transactions, ready=1 once the facet is readable.
            db.execute('CREATE TABLE IF NOT EXISTS exporter_facets (round INTEGER PRIMARY KEY, '
                       'source TEXT NOT NULL, ready INTEGER NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS exporter_buckets (round INTEGER NOT NULL, bucket INTEGER NOT NULL, '
                       'count INTEGER NOT NULL, PRIMARY KEY (round, bucket)) WITHOUT ROWID')
            db.execute('CREATE TABLE IF NOT EXISTS exporter_meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL)')

    def _connect(self):
        db = sqlite3.connect(self.path, timeout=3)
        db.execute('PRAGMA busy_timeout=3000')
        return db

    @contextmanager
    def _db(self, write=False):
        with closing(self._connect()) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    def snapshot(self):
        """Read every cumulative bucket (zeroes included) at one consistent point."""
        with self._db() as db:
            counts = [0] * (len(self.limits) + 1)
            for bucket, count in db.execute('SELECT bucket, count FROM samples'):
                counts[bucket] = count
            return tuple(counts)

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


class Exporter:
    """Durable, resumable per-round facets over one collector's cumulative buckets.

    At most two unacknowledged rounds may be retained. A facet is a snapshot of
    every cumulative bucket taken at one consistent read; it survives exporter
    process exits and can be paged by a different process. Buckets are built in
    short transactions and no read lock is held while a receiver is slow, so
    ``record`` in other processes is never blocked on an export.
    """

    MAX_BUCKETS = 1 << 14
    MAX_PAGE = 1 << 8
    MAX_PENDING = 2

    def __init__(self, collector, source):
        self.collector = collector
        if not isinstance(source, str) or not source:
            raise ValueError('source must be a nonempty string')
        self.source = source

    def _buckets(self):
        return len(self.collector.limits) + 1

    def open(self, round):
        if type(round) is not int or round < 1:
            raise ValueError('round must be a positive integer')
        if self._buckets() > self.MAX_BUCKETS:
            raise ValueError('at most 16384 buckets per source')
        with self.collector._db(True) as db:
            last_ack_row = db.execute("SELECT value FROM exporter_meta WHERE key='last_ack'").fetchone()
            last_ack = last_ack_row[0] if last_ack_row is not None else 0
            if round <= last_ack:
                raise ValueError('round already acknowledged')
            row = db.execute('SELECT source, ready FROM exporter_facets WHERE round=?', (round,)).fetchone()
            if row is not None:
                if row[0] != self.source:
                    raise ValueError('facet source does not match this exporter')
                if row[1] == 1:
                    # Reopening an open, unacknowledged round reuses the same facet.
                    return
                # A previous process died while building this round: take it over.
                db.execute('DELETE FROM exporter_buckets WHERE round=?', (round,))
                db.execute('DELETE FROM exporter_facets WHERE round=?', (round,))
            top = db.execute('SELECT COALESCE(MAX(round), ?) FROM exporter_facets', (last_ack,)).fetchone()[0]
            if round != top + 1:
                raise ValueError('rounds must be opened consecutively')
            pending = db.execute('SELECT COUNT(*) FROM exporter_facets').fetchone()[0]
            if pending >= self.MAX_PENDING:
                raise ValueError('too many unacknowledged rounds')
            db.execute('INSERT INTO exporter_facets VALUES (?,?,0)', (round, self.source))
        # Consistent read snapshot, outside the write transaction: WAL readers do
        # not block concurrent record() calls in other processes.
        counts = self.collector.snapshot()
        # Rebuild the per-bucket rows in short transactions so the lock is never
        # held while the receiver is working; extra state stays linear in buckets.
        for start in range(0, len(counts), self.MAX_PAGE):
            chunk = tuple((round, bucket, count)
                          for bucket, count in enumerate(counts[start:start + self.MAX_PAGE], start))
            with self.collector._db(True) as db:
                db.executemany('INSERT INTO exporter_buckets VALUES (?,?,?)', chunk)
        with self.collector._db(True) as db:
            db.execute('UPDATE exporter_facets SET ready=1 WHERE round=?', (round,))

    def page(self, round, offset, limit):
        if type(round) is not int or type(offset) is not int or type(limit) is not int:
            raise ValueError('round, offset and limit must be integers (not booleans)')
        if round < 1 or offset < 0 or not 1 <= limit <= self.MAX_PAGE:
            raise ValueError('invalid paging arguments')
        total = self._buckets()
        if offset >= total:
            raise ValueError('offset past the last bucket')
        with self.collector._db() as db:
            row = db.execute('SELECT source, ready FROM exporter_facets WHERE round=?', (round,)).fetchone()
            if row is None or row[1] != 1:
                raise ValueError('round is not open')
            source = row[0]
            last = min(offset + limit, total)
            counts = tuple(db.execute(
                'SELECT count FROM exporter_buckets WHERE round=? AND bucket>=? AND bucket<? ORDER BY bucket',
                (round, offset, last)).fetchall())
        return (source, round, self.collector.limits, offset, tuple(value for (value,) in counts))

    def ack(self, round):
        if type(round) is not int or round < 1:
            raise ValueError('round must be a positive integer')
        with self.collector._db(True) as db:
            row = db.execute('SELECT source, ready FROM exporter_facets WHERE round=?', (round,)).fetchone()
            last_ack = db.execute("SELECT value FROM exporter_meta WHERE key='last_ack'").fetchone()
            last_ack = last_ack[0] if last_ack is not None else 0
            if round <= last_ack:
                # Repeated acknowledgement of an already delivered round is a no-op.
                return
            if row is None:
                raise ValueError('round was never opened')
            if row[1] != 1:
                raise ValueError('round is not ready')
            if round != last_ack + 1:
                raise ValueError('acknowledgements must arrive in order')
            db.execute('DELETE FROM exporter_buckets WHERE round=?', (round,))
            db.execute('DELETE FROM exporter_facets WHERE round=?', (round,))
            db.execute('INSERT INTO exporter_meta VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value',
                       ('last_ack', round))


def _is_int(value):
    return type(value) is int


class Rollup:
    """Assemble per-source cumulative bucket pages into round-by-round SLO verdicts."""

    MAX_SOURCES = 8
    MAX_PAGE = 1 << 8

    def __init__(self, sources, threshold, percent):
        if not isinstance(sources, dict) or not 1 <= len(sources) <= self.MAX_SOURCES:
            raise ValueError('expected 1 to 8 source layouts')
        layouts = {}
        for name, bounds in sources.items():
            if not isinstance(name, str) or not name:
                raise ValueError('source names must be nonempty strings')
            bounds = tuple(bounds)
            if (not bounds or any(not _is_int(n) or not 0 <= n < 2**63 for n in bounds)
                    or tuple(sorted(set(bounds))) != bounds):
                raise ValueError('expected strictly increasing nonnegative bounds')
            layouts[name] = bounds
        if not _is_int(threshold) or not 0 <= threshold < 2**63:
            raise ValueError('threshold must be an integer in [0, 2**63-1]')
        if not _is_int(percent) or not 0 <= percent <= 100:
            raise ValueError('percent must be an integer in [0, 100]')
        self.layouts = layouts
        self.threshold = threshold
        self.percent = percent
        self.published = 0
        self._latest = None
        # round -> {source: {bucket: count}} for the next two not-yet-published rounds
        self._staging = {}
        # round -> {source: (cumulative counts incl. zeros)} for the baseline
        # and the most recently published round, used for cumulative differences.
        self._reference = {}

    def accept(self, page):
        if not isinstance(page, tuple) or len(page) != 5:
            raise ValueError('page must be (source, round, limits, offset, counts)')
        source, round, limits, offset, counts = page
        if not isinstance(source, str) or not source:
            raise ValueError('invalid source')
        if not _is_int(round) or not _is_int(offset):
            raise ValueError('round and offset must be integers')
        if round < 1 or offset < 0:
            raise ValueError('round and offset must be nonnegative in range')
        if source not in self.layouts:
            raise ValueError('unconfigured source')
        if not isinstance(limits, tuple) or not isinstance(counts, tuple):
            raise ValueError('limits and counts must be tuples')
        if limits != self.layouts[source]:
            raise ValueError('page layout does not match the configured source')
        width = len(limits) + 1
        if offset >= width:
            raise ValueError('page offset out of range')
        if not counts or len(counts) > self.MAX_PAGE or offset + len(counts) > width:
            raise ValueError('page length out of range')
        if any(not _is_int(c) or c < 0 for c in counts):
            raise ValueError('counts must be nonnegative integers')
        if round <= self.published:
            # Pages for already published rounds are ignored.
            return
        if round > self.published + 2:
            raise ValueError('only the next round and the one after may be staged')

        per_source = self._staging.setdefault(round, {}).setdefault(source, {})
        incoming = {}
        for shift, count in enumerate(counts):
            bucket = offset + shift
            existing = per_source.get(bucket)
            if existing is not None and existing != count:
                raise ValueError('conflicting count for the same bucket')
            incoming[bucket] = count
        # Commit only after the whole page has validated, so a rejected page
        # leaves no partial data behind.
        per_source.update(incoming)

    def _is_complete(self, round):
        per_source = self._staging.get(round, {})
        if set(per_source) != set(self.layouts):
            return False
        return all(len(per_source[name]) == len(self.layouts[name]) + 1 for name in self.layouts)

    def _cumulative(self, round, source):
        return tuple(self._staging[round][source][bucket]
                     for bucket in range(len(self.layouts[source]) + 1))

    def _bounds(self, source, bucket):
        # Collector.record assigns bucket = bisect_left(limits, latency), so each
        # bound value belongs to the bucket at its index. The resulting buckets are
        # closed integer intervals; the overflow bucket runs to the largest latency.
        limits = self.layouts[source]
        low = 0 if bucket == 0 else limits[bucket - 1] + 1
        high = 2**63 - 1 if bucket == len(limits) else limits[bucket]
        return low, high

    def _interval(self, current, previous, source):
        """Bounds on the new (between-round) observations strictly over threshold.

        Each bucket covers an integer interval. Buckets entirely above the
        threshold contribute all new observations to both bounds; a straddling
        bucket contributes only to the upper bound, tightened below by the
        pigeonhole argument: of ``delta`` new observations in a straddling
        bucket, at most the integer slots at or below the threshold can fail the
        threshold, so any beyond that many must be strictly above it.
        """
        if any(count < previous[bucket] for bucket, count in enumerate(current)):
            raise ValueError('cumulative count decreased')
        lower = upper = 0
        for bucket, count in enumerate(current):
            delta = count - previous[bucket]
            if not delta:
                continue
            low, high = self._bounds(source, bucket)
            if low > self.threshold:
                lower += delta
                upper += delta
            elif high > self.threshold:
                upper += delta
                safe_slots = self.threshold - low + 1
                lower += max(0, delta - safe_slots)
        return lower, upper

    def advance(self):
        next_round = self.published + 1
        if not self._is_complete(next_round):
            return None
        if next_round == 1:
            result = (1, 'baseline', 0, 0, 0)
            self._reference[1] = {source: self._cumulative(1, source) for source in self.layouts}
        else:
            previous = self._reference[self.published]
            currents = {source: self._cumulative(next_round, source) for source in self.layouts}
            try:
                intervals = {
                    source: self._interval(currents[source], previous[source], source)
                    for source in self.layouts}
            except ValueError:
                # A cumulative regression invalidates this round's staging; the
                # pages can be retransmitted while the previous result stands.
                self._staging.pop(next_round, None)
                raise
            total = sum(sum(currents[source][bucket] - previous[source][bucket]
                            for bucket in range(len(currents[source])))
                        for source in self.layouts)
            lower = sum(interval[0] for interval in intervals.values())
            upper = sum(interval[1] for interval in intervals.values())
            if total == 0:
                status = 'empty'
            elif lower * 100 > self.percent * total:
                status = 'alert'
            elif upper * 100 <= self.percent * total:
                status = 'quiet'
            else:
                status = 'unknown'
            result = (next_round, status, total, lower, upper)
            self._reference[next_round] = currents
            del self._reference[self.published]
        self.published = next_round
        self._staging.pop(next_round, None)
        self._latest = result
        return result

    def latest(self):
        return self._latest
