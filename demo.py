from pathlib import Path
from tempfile import TemporaryDirectory

from exemplars import Bucket, Collector


EXPECTED = (Bucket(0, 2, 'slow', 10), Bucket(1, 1, 'overflow', 12))


def exercise(path):
    metrics = Collector(path, [10])
    metrics.record(3, 'quick', 'read')
    metrics.record(10, 'slow', 'retry')
    metrics.record(12, 'overflow', 'waiting')
    try:
        metrics.record(9, 'slow', 'different')
    except ValueError:
        pass
    else:
        raise AssertionError('conflicting trace accepted')
    reopened = Collector(path, [10])
    return reopened.histogram(), reopened.trace('slow')


if __name__ == '__main__':
    with TemporaryDirectory() as temp:
        assert exercise(Path(temp) / 'metrics.db') == (EXPECTED, 'retry')
        print('buckets=2,1 exemplar=slow detail=retry conflicting_trace=rejected')
