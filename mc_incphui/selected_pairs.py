"""Sparse exact TWU and hourly occurrence summaries for selected item pairs."""

from collections import defaultdict
from itertools import combinations
import json

from mc_incphui.server import wire
from mc_incphui.stats_only.client import StatisticsClient


def batch_pairs(block, items):
    """Each selected pair is generated only from two items in one transaction."""
    transactions = defaultdict(list)
    for index, item in enumerate(items):
        values = block.item_blocks.get(item)
        if values is not None:
            for tid in values.tids:
                transactions[tid].append(index)
    totals = defaultdict(int)
    for tid, present in transactions.items():
        if len(present) >= 2:
            utility = block.transaction_utility[tid]
            for left, right in combinations(present, 2):
                totals[left * len(items) + right] += utility
    return totals


class PairClient(StatisticsClient):
    def reply(self, request):
        if request.get("protocol") != "selected_pair_summary_v1":
            return super().reply(request)
        self._ready()
        if (request["start"], request["end"]) != (self.start, self.end):
            raise ValueError("stale selected-pair request")
        items = request["items"]
        if list(sorted(set(items))) != items:
            raise ValueError("selected items must be sorted and unique")
        scope = request["scope"]
        if scope == "full":
            totals, masks = defaultdict(int), defaultdict(int)
            for block in self.slots:
                bit = 1 << (block.batch_id - self.start)
                for key, total in batch_pairs(block, items).items():
                    totals[key] += total
                    masks[key] |= bit
            statistics = [[key, value, format(masks[key], "x")] for key, value in totals.items()]
            expired = []
        elif scope == "delta":
            if (self.change["from"] != request["end"] - 1 or self.expired_block is None
                    or self.expired_block.batch_id != self.start - 1):
                raise ValueError("selected-pair delta needs one completed transition")
            added = self.slots[self.end % self.width]
            statistics = [[key, value, "1"] for key, value in batch_pairs(added, items).items()]
            expired = list(batch_pairs(self.expired_block, items).items())
        else:
            raise ValueError("unknown selected-pair scope")
        return dict(client=self.client_id, end=self.end, scope=scope,
                    statistics=statistics, expired=expired)


class PairSnapshot:
    def __init__(self, items, width):
        self.items = tuple(items)
        self.width = width
        self.keys = {i * len(items) + j: (items[i], items[j])
                     for i, j in combinations(range(len(items)), 2)}
        self.entries = {}

    def refresh(self, clients, start, end, previous, metrics):
        scope = "delta" if previous is not None else "full"
        request = wire(dict(protocol="selected_pair_summary_v1", start=start, end=end,
                            scope=scope, items=list(self.items)))
        totals, masks, expired_totals = defaultdict(int), defaultdict(int), defaultdict(int)
        for client in clients:
            payload = wire(client.reply(json.loads(request)))
            response = json.loads(payload)
            if (response["client"], response["end"], response["scope"]) != (client.client_id, end, scope):
                raise ValueError("unexpected selected-pair response")
            metrics["bytes_down"] += len(request)
            metrics["bytes_up"] += len(payload)
            metrics["messages_down"] += 1
            metrics["messages_up"] += 1
            metrics["pair_bytes"] += len(request) + len(payload)
            metrics["pair_queries"] += 1
            seen = set()
            for key, total, encoded in response["statistics"]:
                mask = int(encoded, 16)
                if (key not in self.keys or key in seen or type(total) is not int or total < 0
                        or not 0 < mask < 1 << (self.width if scope == "full" else 1)):
                    raise ValueError("invalid selected-pair statistics")
                seen.add(key)
                totals[key] += total
                masks[key] |= mask
            seen.clear()
            for key, total in response["expired"]:
                if scope != "delta" or key not in self.keys or key in seen or type(total) is not int or total < 0:
                    raise ValueError("invalid expired selected-pair statistics")
                seen.add(key)
                expired_totals[key] += total
        if previous is None:
            self.entries = {key: (amount, masks[key]) for key, amount in totals.items()}
        else:
            entries = {}
            for key in previous.entries.keys() | totals.keys() | expired_totals.keys():
                old_total, old_mask = previous.entries.get(key, (0, 0))
                if bool(old_mask & 1) != (key in expired_totals):
                    raise ValueError("selected-pair expiry contradicts the previous exact mask")
                total = old_total - expired_totals.get(key, 0) + totals.get(key, 0)
                mask = (old_mask >> 1) | (masks.get(key, 0) << (self.width - 1))
                if total < 0 or (total and not mask):
                    raise ValueError("selected-pair contribution underflow")
                if mask:
                    entries[key] = total, mask
            self.entries = entries

    def excluded_extensions(self, min_utility, periodic_ok):
        forbidden = defaultdict(set)
        for key, (left, right) in self.keys.items():
            total, mask = self.entries.get(key, (0, 0))
            if total < min_utility or (periodic_ok is not None and not periodic_ok(mask)):
                forbidden[right].add(left)
        return forbidden
