"""Reserve part of the server budget for exact tracked pair statistics."""

from sys import getsizeof

from mc_incphui.selected_pairs import PairSnapshot


def charge(snapshot, full_totals=None):
    if snapshot is None:
        return 0
    charged = (getsizeof(snapshot) + getsizeof(dict(vars(snapshot))) + getsizeof(snapshot.items)
               + sum(map(getsizeof, snapshot.items)) + getsizeof(snapshot.width) + getsizeof(snapshot.keys))
    for index, pair in snapshot.keys.items():
        charged += getsizeof(index) + getsizeof(pair) + sum(map(getsizeof, pair))
    if full_totals is None:
        entries = snapshot.entries
    else:
        upper = full_totals, (1 << snapshot.width) - 1
        entries = dict.fromkeys(snapshot.keys, upper)
    charged += getsizeof(entries)
    for index, entry in entries.items():
        charged += getsizeof(index) + getsizeof(entry) + sum(map(getsizeof, entry))
    return charged


def choose(eligible, singleton, width, max_items, budget, window_utility):
    ranked = sorted(eligible, key=lambda item: (
        -bin(singleton[(item,)].mask).count("1"), -singleton[(item,)].twu, item))[:max_items]
    for count in range(len(ranked), 1, -1):
        snapshot = PairSnapshot(sorted(ranked[:count]), width)
        if charge(snapshot, full_totals=window_utility) <= budget:
            return snapshot
    return None
