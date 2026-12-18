from datetime import date
from itertools import combinations

from rounds import round_robin, weeks


def test_weeks_start_wednesday():
    w = weeks(date(2026, 9, 11), date(2027, 1, 3))  # a Friday
    assert w[0][0] == date(2026, 9, 16)
    assert all(s.weekday() == 2 and (e - s).days == 6 for s, e in w)
    assert w[-1][0] <= date(2027, 1, 3)
    assert weeks(date(2026, 9, 16), date(2026, 9, 16)) == [(date(2026, 9, 16), date(2026, 9, 22))]
    assert weeks(date(2027, 2, 1), date(2027, 1, 3)) == []


def test_round_robin_even():
    ids = list(range(1, 7))
    sched = round_robin(ids, 5)
    for pairs in sched:
        assert sorted(x for p in pairs for x in p) == ids
    seen = [frozenset(p) for pairs in sched for p in pairs]
    assert len(set(seen)) == len(seen) == len(list(combinations(ids, 2)))


def test_round_robin_odd_bye():
    ids = [10, 20, 30, 40, 50]
    sched = round_robin(ids, 12)
    byes = []
    for pairs in sched:
        assert sorted(x for p in pairs for x in p if x is not None) == ids
        bye = [p for p in pairs if p[1] is None]
        assert len(bye) == 1
        byes.append(bye[0][0])
    assert set(byes[:5]) == set(ids)  # everyone sits once per cycle
    assert round_robin([7], 2) == [[(7, None)], [(7, None)]]
    assert round_robin([], 2) == [[], []]
