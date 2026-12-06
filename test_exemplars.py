import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import EXPECTED, exercise
from exemplars import Bucket, Collector


class CollectorTests(unittest.TestCase):
    def test_exemplar_and_detail_remain_joinable_after_reopen(self):
        with TemporaryDirectory() as temp:
            self.assertEqual(exercise(Path(temp) / 'metrics.db'), (EXPECTED, 'retry'))

    def test_equal_latency_keeps_first_exemplar_and_counts_both(self):
        with TemporaryDirectory() as temp:
            store = Collector(Path(temp) / 'metrics.db', [0, 10])
            store.record(10, 'first', 'warm')
            store.record(10, 'second', 'cold')
            self.assertEqual(store.histogram(), (Bucket(1, 2, 'first', 10),))
            self.assertEqual(store.trace('second'), 'cold')
