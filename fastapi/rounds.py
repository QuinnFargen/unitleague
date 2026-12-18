"""Round weeks and H2H schedule for odd.round. No DB access, so it can be tested on its own."""
from datetime import date, timedelta


def weeks(start: date, end: date) -> list[tuple[date, date]]:
    """Wed–Tue weeks from the next Wednesday on/after `start` (today if Wed), while start_dt <= `end`."""
    wed = start + timedelta(days=(2 - start.weekday()) % 7)
    out = []
    while wed <= end:
        out.append((wed, wed + timedelta(days=6)))
        wed += timedelta(days=7)
    return out


def round_robin(ids: list, n_rounds: int) -> list[list[tuple]]:
    """Circle-method pairings per round as (home, away); away is None for a bye. Repeats after n-1 rounds."""
    slots = list(ids) + ([None] if len(ids) % 2 else [])
    n = len(slots)
    if n == 0:
        return [[] for _ in range(n_rounds)]
    rounds = []
    for r in range(n_rounds):
        k = r % (n - 1)
        rest = slots[1:]
        order = [slots[0]] + rest[-k:] + rest[:-k] if k else slots
        pairs = []
        for i in range(n // 2):
            a, b = order[i], order[n - 1 - i]
            if r % 2:  # alternate home/away
                a, b = b, a
            if a is None:  # bye runner always goes in the home slot
                a, b = b, None
            pairs.append((a, b))
        rounds.append(pairs)
    return rounds
