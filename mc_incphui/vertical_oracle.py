"""Independent centralized exact PHUI miner using vertical TID-set intersection."""

from collections import defaultdict
import json
import math
from pathlib import Path

from mc_incphui.io import pattern_digest


def load_hourly_transactions(path, max_length):
    """Load transactions grouped by hour with top-L utility upper bounds."""
    hours = defaultdict(list)
    with Path(path).open(encoding="utf-8-sig") as stream:
        for line in stream:
            if not line.strip():
                continue
            row = json.loads(line)
            values = dict(row["values"])
            top_sum = sum(sorted(values.values(), reverse=True)[:max_length])
            hours[row["batch"]].append((row["batch"], values, top_sum))
    return hours


def mine_window_exact(hours, end, width, constraints):
    """Mine all exact periodic high-utility itemsets in [end - width + 1, end]."""
    start = end - width + 1
    theta = constraints.min_utility
    max_len = constraints.max_length
    db = [row for t in range(start, end + 1) for row in hours.get(t, ())]

    tidsets = defaultdict(set)
    for idx, (_, values, _) in enumerate(db):
        for item in values:
            tidsets[item].add(idx)

    def periodicity_stats(tids):
        if not tids:
            return None
        positions = sorted({db[i][0] - (start - 1) for i in tids})
        gaps = [y - x for x, y in zip([0] + positions, positions + [width])]
        max_p = max(gaps)
        if max_p > constraints.max_period:
            return None
        inner = gaps[1:-1]
        min_p = min(inner) if inner else math.inf
        avg_p = width / (len(positions) + 1)
        if min_p < constraints.min_period:
            return None
        if avg_p < constraints.min_average or avg_p > constraints.max_average:
            return None
        bitmap = sum(1 << (p - 1) for p in positions)
        return {
            "max_period": max_p,
            "min_period": min_p,
            "support_batches": len(positions),
            "average_period": avg_p,
            "bitmap": bitmap,
        }

    def max_gap_ok(tids):
        if not tids:
            return False
        positions = sorted({db[i][0] - (start - 1) for i in tids})
        gaps = [y - x for x, y in zip([0] + positions, positions + [width])]
        return max(gaps) <= constraints.max_period

    usable = [
        item
        for item, tids in sorted(tidsets.items())
        if sum(db[i][2] for i in tids) >= theta and max_gap_ok(tids)
    ]

    found = {}

    def dfs(prefix, tids, choices):
        stats = periodicity_stats(tids)
        if stats is not None:
            utility = sum(sum(db[i][1][it] for it in prefix) for i in tids)
            if utility >= theta:
                found[prefix] = dict(stats, utility=utility)
        if len(prefix) == max_len:
            return
        for pos, item in enumerate(choices):
            shared = tids & tidsets[item]
            if not shared:
                continue
            if sum(db[i][2] for i in shared) < theta or not max_gap_ok(shared):
                continue
            dfs(prefix + (item,), shared, choices[pos + 1 :])

    for pos, item in enumerate(usable):
        dfs((item,), tidsets[item], usable[pos + 1 :])

    return found, pattern_digest(found)
