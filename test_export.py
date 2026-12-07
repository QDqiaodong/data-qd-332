import sqlite3
import threading
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from exemplars import Collector, Exporter, Rollup


class ExporterTests(unittest.TestCase):
    def setUp(self):
        self.temp = TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / 'metrics.db'

    def test_facet_is_a_stable_consistent_snapshot(self):
        collector = Collector(self.path, [10, 20])
        exporter = Exporter(collector, 'A')
        collector.record(1, 't1', 'd')
        exporter.open(1)
        page = exporter.page(1, 0, 256)
        self.assertEqual(page, ('A', 1, (10, 20), 0, (1, 0, 0)))
        # Records after the facet opened do not mutate the retained snapshot.
        collector.record(11, 't2', 'd')
        self.assertEqual(exporter.page(1, 0, 256)[4], (1, 0, 0))
        # Reopening the same unacknowledged round keeps the original facet.
        exporter.open(1)
        self.assertEqual(exporter.page(1, 0, 256)[4], (1, 0, 0))
        exporter.open(2)
        self.assertEqual(exporter.page(2, 0, 256)[4], (1, 1, 0))

    def test_paging_offsets_zero_buckets_and_short_last_page(self):
        collector = Collector(self.path, [10, 20, 30])
        exporter = Exporter(collector, 'A')
        exporter.open(1)
        self.assertEqual(exporter.page(1, 1, 2), ('A', 1, (10, 20, 30), 1, (0, 0)))
        self.assertEqual(exporter.page(1, 3, 2), ('A', 1, (10, 20, 30), 3, (0,)))
        for args in ((1, 4, 1), (1, 0, 0), (1, 0, 257), (0, 0, 1), (1, -1, 1)):
            with self.assertRaises(ValueError):
                exporter.page(*args)
        with self.assertRaises(ValueError):
            exporter.page(True, 0, 1)

    def test_round_lifecycle_and_invalid_arguments(self):
        collector = Collector(self.path, [10])
        exporter = Exporter(collector, 'A')
        with self.assertRaises(ValueError):
            Exporter(collector, '')
        with self.assertRaises(ValueError):
            exporter.open(0)
        with self.assertRaises(ValueError):
            exporter.open(True)
        exporter.open(1)
        exporter.open(2)
        with self.assertRaises(ValueError):
            exporter.open(4)       # skipping a round
        with self.assertRaises(ValueError):
            exporter.open(3)       # two unacknowledged rounds already held
        # Unopened and not-ready rounds are unreadable.
        with self.assertRaises(ValueError):
            exporter.page(3, 0, 1)
        exporter.ack(1)
        exporter.ack(1)            # duplicate acknowledgement is a no-op
        with self.assertRaises(ValueError):
            exporter.page(1, 0, 1)
        with self.assertRaises(ValueError):
            exporter.open(1)       # reopening an acknowledged round
        with self.assertRaises(ValueError):
            exporter.ack(3)        # out-of-order acknowledgement
        with self.assertRaises(ValueError):
            exporter.ack(9)        # never opened
        exporter.ack(2)
        exporter.open(3)           # slot freed by acknowledgement

    def test_facet_survives_exporter_process_exit_and_partial_build(self):
        collector = Collector(self.path, [10, 20])
        exporter = Exporter(collector, 'A')
        collector.record(1, 't1', 'd')
        exporter.open(1)
        exporter.ack(1)
        collector.record(11, 't2', 'd')
        exporter.open(2)
        first = exporter.page(2, 0, 2)
        self.assertEqual(first, ('A', 2, (10, 20), 0, (1, 1)))
        # Simulate an exporter process exit: brand new collector/exporter handles.
        reopened_collector = Collector(self.path, [10, 20])
        reopened = Exporter(reopened_collector, 'A')
        self.assertEqual(reopened.page(2, 2, 2), ('A', 2, (10, 20), 2, (0,)))
        # A half-built facet left by a crashed process is taken over cleanly.
        with reopened_collector._db(True) as db:
            db.execute('INSERT INTO exporter_facets VALUES (3, ?, 0)', ('A',))
            db.execute('INSERT INTO exporter_buckets VALUES (3, 0, 9)')
        reopened.open(3)
        self.assertEqual(reopened.page(3, 0, 256)[4], (1, 1, 0))

    def test_exporter_source_is_fixed_per_collector(self):
        collector = Collector(self.path, [10])
        Exporter(collector, 'A').open(1)
        with self.assertRaises(ValueError):
            Exporter(collector, 'B').open(1)

    def test_bucket_cap_is_enforced(self):
        collector = Collector(Path(self.temp.name) / 'big.db', list(range(1, 16384)))
        exporter = Exporter(collector, 'A')
        exporter.open(1)             # 16384 buckets is allowed
        too_big = Collector(Path(self.temp.name) / 'bigger.db', list(range(1, 16385)))
        with self.assertRaises(ValueError):
            Exporter(too_big, 'A').open(1)

    def test_export_does_not_block_records_in_other_threads(self):
        collector = Collector(self.path, [10, 20])
        exporter = Exporter(collector, 'A')
        for i in range(50):
            collector.record(i % 25, f't{i}', 'd')
        errors = []

        def worker():
            try:
                for i in range(200):
                    collector.record(i % 25, f'r{i}', 'd')
            except sqlite3.Error as exc:
                errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(4)]
        for thread in threads:
            thread.start()
        for round in range(1, 6):
            exporter.open(round)
            for offset in range(0, 3, 2):
                exporter.page(round, offset, 2)
            exporter.ack(round)
        for thread in threads:
            thread.join()
        self.assertEqual(errors, [])


def _pages(source, round, limits, counts, page_size=256):
    width = len(limits) + 1
    for offset in range(0, width, page_size):
        yield (source, round, tuple(limits), offset,
               tuple(counts[offset:offset + page_size]))


class RollupTests(unittest.TestCase):
    def make(self, threshold=10, percent=50):
        return Rollup({'A': (10, 20), 'B': (15,)}, threshold, percent)

    def feed(self, rollup, round, a, b):
        for page in _pages('A', round, (10, 20), a):
            rollup.accept(page)
        for page in _pages('B', round, (15,), b):
            rollup.accept(page)

    def test_acceptance_scenario_end_to_end(self):
        with TemporaryDirectory() as temp:
            path_a = Path(temp) / 'a.db'
            path_b = Path(temp) / 'b.db'
            collector_a = Collector(path_a, [10, 20])
            collector_b = Collector(path_b, [15])
            exporter_a = Exporter(collector_a, 'A')
            exporter_b = Exporter(collector_b, 'B')

            # Round 1 baseline: one latency-1 observation per source.
            collector_a.record(1, 'a1', 'da')
            collector_b.record(1, 'b1', 'db')
            exporter_a.open(1)
            exporter_b.open(1)
            rollup = self.make()
            for page in _pages('A', 1, (10, 20), exporter_a.page(1, 0, 256)[4]):
                rollup.accept(page)
            for page in _pages('B', 1, (15,), exporter_b.page(1, 0, 256)[4]):
                rollup.accept(page)
            self.assertEqual(rollup.advance(), (1, 'baseline', 0, 0, 0))
            self.assertEqual(rollup.latest(), (1, 'baseline', 0, 0, 0))

            # Round 2: A gains 11; the A exporter ships a first page and exits.
            collector_a.record(11, 'a2', 'da')
            collector_b.record(15, 'b2', 'db')
            exporter_a.open(2)
            exporter_b.open(2)
            rollup.accept(exporter_a.page(2, 0, 2))   # first A fragment only
            for page in _pages('B', 2, (15,), exporter_b.page(2, 0, 256)[4]):
                rollup.accept(page)

            # A different process takes over and continues the A source. The
            # baseline round was delivered and acknowledged, freeing a facet slot.
            # It records 18 before reopening, so the retained round-2 facet already
            # covers 11 and 18; 19 is only recorded after the round-3 snapshot.
            collector_a2 = Collector(path_a, [10, 20])
            exporter_a2 = Exporter(collector_a2, 'A')
            collector_a2.record(18, 'a3', 'da')
            exporter_a2.open(2)                        # reuse the original facet
            # The delivered baseline can now be acknowledged, freeing a facet slot
            # so the fast source can cut round 3 while round 2 is still unconfirmed.
            exporter_a2.ack(1)
            exporter_b.ack(1)
            exporter_a2.open(3)                        # cut round 3 before 19 lands
            collector_a2.record(19, 'a4', 'da')
            exporter_b.open(3)
            # Round 3 for both sources arrives while round 2 is still missing a tail.
            for page in _pages('A', 3, (10, 20), exporter_a2.page(3, 0, 256)[4]):
                rollup.accept(page)
            for page in _pages('B', 3, (15,), exporter_b.page(3, 0, 256)[4]):
                rollup.accept(page)
            self.assertIsNone(rollup.advance())
            self.assertEqual(rollup.latest(), (1, 'baseline', 0, 0, 0))

            # Retransmit the missing round-2 tail; nothing may skip round 2.
            rollup.accept(exporter_a2.page(2, 2, 2))
            # A bucket [10,19] holds two new observations with only integer slot 10
            # safe, so 1..2 are over threshold; B's new one only feeds the upper.
            self.assertEqual(rollup.advance(), (2, 'unknown', 2, 1, 2))
            self.assertEqual(rollup.latest(), (2, 'unknown', 2, 1, 2))
            # The single new round-3 observation (19) joins a straddling bucket whose
            # only safe slot is already occupied, so it must be over the threshold.
            self.assertEqual(rollup.advance(), (3, 'alert', 1, 1, 1))

            # Active A histogram keeps the slowest exemplar; facets remain readable.
            histogram = {bucket.index: bucket for bucket in collector_a2.histogram()}
            self.assertEqual(histogram[1].latency, 19)
            self.assertEqual(exporter_a2.page(2, 1, 1)[4], (1,))
            self.assertEqual(exporter_a2.page(3, 1, 1)[4], (2,))

    def test_overlapping_out_of_order_pages_merge(self):
        rollup = self.make()
        rollup.accept(('A', 1, (10, 20), 0, (1, 1)))
        rollup.accept(('A', 1, (10, 20), 2, (0,)))      # overlapping offset, same value
        rollup.accept(('B', 1, (15,), 1, (2,)))
        rollup.accept(('B', 1, (15,), 0, (3,)))
        self.assertEqual(rollup.advance(), (1, 'baseline', 0, 0, 0))

    def test_rejected_pages_leave_no_partial_data(self):
        rollup = self.make()
        with self.assertRaises(ValueError):
            rollup.accept(('C', 1, (10, 20), 0, (1, 0, 0)))       # unknown source
        with self.assertRaises(ValueError):
            rollup.accept(('A', 1, (10, 30), 0, (1, 0, 0)))       # layout mismatch
        with self.assertRaises(ValueError):
            rollup.accept(('A', 1, (10, 20), 3, (1,)))            # offset out of range
        with self.assertRaises(ValueError):
            rollup.accept(('A', 1, (10, 20), 0, (1, -1, 0)))      # negative count
        with self.assertRaises(ValueError):
            rollup.accept(('A', 1, (10, 20), 0, ()))              # empty page
        with self.assertRaises(ValueError):
            rollup.accept(('A', 1, (10, 20), 0, (True, 0, 0)))    # bool count
        rollup.accept(('A', 1, (10, 20), 0, (1, 0, 0)))
        with self.assertRaises(ValueError):
            rollup.accept(('A', 1, (10, 20), 0, (2, 0, 0)))       # conflict
        self.assertEqual(rollup._staging[1]['A'], {0: 1, 1: 0, 2: 0})
        rollup.accept(('B', 1, (15,), 0, (0, 0)))
        rollup.advance()                                           # publish the baseline
        rollup.accept(('A', 2, (10, 20), 0, (1, 0, 0)))           # next round present
        rollup.accept(('A', 3, (10, 20), 0, (1, 0, 0)))           # next+1 allowed
        self.assertIn(3, rollup._staging)
        with self.assertRaises(ValueError):
            rollup.accept(('A', 4, (10, 20), 0, (1, 0, 0)))       # too far ahead
        self.assertNotIn(4, rollup._staging)

    def test_window_and_published_round_handling(self):
        rollup = self.make()
        self.feed(rollup, 1, (1, 0, 0), (1, 0))
        rollup.advance()
        rollup.accept(('A', 1, (10, 20), 0, (9, 9, 9)))           # published: ignored
        self.assertEqual(rollup._staging, {})
        with self.assertRaises(ValueError):
            rollup.accept(('A', 4, (10, 20), 0, (1, 0, 0)))       # past the two-round window
        rollup.accept(('A', 2, (10, 20), 0, (1, 0, 0)))           # next round present
        rollup.accept(('A', 3, (10, 20), 0, (1, 0, 0)))           # next+1 allowed
        self.assertIn(3, rollup._staging)
        with self.assertRaises(ValueError):
            rollup.accept(('A', 4, (10, 20), 0, (1, 0, 0)))

    def test_regression_clears_staging_and_can_retransmit(self):
        rollup = self.make()
        self.feed(rollup, 1, (5, 0, 0), (1, 0))
        rollup.advance()
        self.feed(rollup, 2, (4, 0, 0), (1, 0))                   # A count fell
        with self.assertRaises(ValueError):
            rollup.advance()
        self.assertNotIn(2, rollup._staging)
        self.assertEqual(rollup.latest(), (1, 'baseline', 0, 0, 0))
        self.feed(rollup, 2, (6, 0, 0), (1, 0))                   # retransmit
        self.assertEqual(rollup.advance(), (2, 'quiet', 1, 0, 0))

    def test_statuses_and_integer_interval_bounds(self):
        rollup = self.make(percent=50)
        self.feed(rollup, 1, (0, 0, 0), (0, 0))
        rollup.advance()
        self.feed(rollup, 2, (0, 0, 0), (0, 0))
        self.assertEqual(rollup.advance(), (2, 'empty', 0, 0, 0))
        # B's overflow bucket [15, 2^63-1] is entirely above threshold 10.
        self.feed(rollup, 3, (0, 0, 0), (0, 1))
        self.assertEqual(rollup.advance(), (3, 'alert', 1, 1, 1))
        # A bucket 1 is [11,20], also entirely above the threshold.
        self.feed(rollup, 4, (0, 1, 0), (0, 1))
        self.assertEqual(rollup.advance(), (4, 'alert', 1, 1, 1))
        # A bucket 0 is [0,10], entirely at or below the threshold.
        self.feed(rollup, 5, (1, 1, 0), (0, 1))
        self.assertEqual(rollup.advance(), (5, 'quiet', 1, 0, 0))
        # Three new A observations in [0,10]: none can exceed the threshold.
        self.feed(rollup, 6, (4, 1, 0), (0, 1))
        self.assertEqual(rollup.advance(), (6, 'quiet', 3, 0, 0))
        # B bucket 0 is [0,15] with eleven safe slots 0..10; four new observations
        # may all sit at or below the threshold, so the upper bound alone is nonzero.
        self.feed(rollup, 7, (4, 1, 0), (4, 1))
        self.assertEqual(rollup.advance(), (7, 'unknown', 4, 0, 4))
        # Twenty-four new B observations against eleven safe slots force at least
        # thirteen above the threshold, a lower ratio that clearly exceeds 50%.
        self.feed(rollup, 8, (4, 1, 0), (28, 1))
        self.assertEqual(rollup.advance(), (8, 'alert', 24, 13, 24))
        # A bucket 0 observations only, all can fit at or below the threshold.
        self.feed(rollup, 9, (5, 1, 0), (28, 1))
        self.assertEqual(rollup.advance(), (9, 'quiet', 1, 0, 0))

    def test_percent_boundaries_are_strict(self):
        # percent=0: any upper-bound possibility that could exceed 0% is not quiet;
        # a certain single over-threshold observation is an alert.
        strict = Rollup({'A': (10,)}, 10, 0)
        strict.accept(('A', 1, (10,), 0, (0, 0)))
        strict.advance()
        strict.accept(('A', 2, (10,), 0, (0, 1)))     # overflow [11, 2^63-1]
        self.assertEqual(strict.advance(), (2, 'alert', 1, 1, 1))
        # percent=100: nothing can strictly exceed 100%, so every round is quiet
        # unless it is empty.
        loose = Rollup({'A': (10,)}, 10, 100)
        loose.accept(('A', 1, (10,), 0, (0, 0)))
        loose.advance()
        loose.accept(('A', 2, (10,), 0, (0, 1)))
        self.assertEqual(loose.advance(), (2, 'quiet', 1, 1, 1))

    def test_boolean_arguments_are_rejected_everywhere(self):
        with self.assertRaises(ValueError):
            Rollup({'A': (10,)}, 0, True)
        rollup = self.make()
        for bad in (True, False):
            with self.assertRaises(ValueError):
                rollup.accept(('A', bad, (10, 20), 0, (1, 0, 0)))
            with self.assertRaises(ValueError):
                rollup.accept(('A', 1, (10, 20), bad, (1, 0, 0)))

    def test_constructor_rejects_bad_arguments(self):
        with self.assertRaises(ValueError):
            Rollup({}, 10, 50)
        with self.assertRaises(ValueError):
            Rollup({'A': (10,)}, -1, 50)
        with self.assertRaises(ValueError):
            Rollup({'A': (10,)}, 10, 101)
        with self.assertRaises(ValueError):
            Rollup({'A': (10,)}, True, 50)
        with self.assertRaises(ValueError):
            Rollup({'A': (10,)}, 10, False)
        with self.assertRaises(ValueError):
            Rollup({'A': (10, 5)}, 10, 50)
        with self.assertRaises(ValueError):
            Rollup({'A': ()}, 10, 50)


if __name__ == '__main__':
    unittest.main()
