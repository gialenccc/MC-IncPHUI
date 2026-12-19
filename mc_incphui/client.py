"""168-slot batches, segmented transaction utility lists, aligned time masks.

Single writer, synchronous immutable query round. Only completed contiguous
batches are accepted. Integer money units; no negative utilities.
"""
from array import array
from collections import OrderedDict
from dataclasses import dataclass, field


@dataclass
class UtilityBlock:
    tids: array = field(default_factory=lambda: array("I"))
    iutils: array = field(default_factory=lambda: array("q"))
    rutils: array = field(default_factory=lambda: array("q"))
    sum_i: int = 0
    sum_r: int = 0
    twu: int = 0

    def add(self, tid, iu, ru, tu):
        self.tids.append(tid)
        self.iutils.append(iu)
        self.rutils.append(ru)
        self.sum_i += iu
        self.sum_r += ru
        self.twu += tu


@dataclass
class BatchBlock:
    batch_id: int
    transaction_count: int
    batch_total_utility: int
    transaction_utility: array
    item_blocks: dict

    @property
    def touched_items(self):
        return self.item_blocks.keys()


@dataclass
class ItemEntry:
    blocks: dict = field(default_factory=dict)
    utility: int = 0
    remaining: int = 0
    twu: int = 0
    physical_mask: int = 0


class ListClient:
    def __init__(self, client_id, width=168, cache_size=64):
        if width < 1 or cache_size < 0:
            raise ValueError("invalid window/cache size")
        self.client_id, self.width, self.cache_size = client_id, width, cache_size
        self.slots = [None] * width
        self.items = {}
        self.first = self.end = None
        self.total_utility = 0
        self.cache = OrderedDict()
        self.joins = self.join_comparisons = self.cache_hits = 0

    @property
    def start(self):
        return self.end - self.width + 1

    def _ready(self):
        if self.end is None or self.end - self.first + 1 < self.width:
            raise ValueError("full window required")

    def _prepare(self, batch, rows):
        if (type(batch) is not int or batch < 1 or
                (self.end is not None and batch != self.end + 1)):
            raise ValueError("append each completed hour, including empty hours")
        blocks, tus = {}, array("q")
        for tid, tx in enumerate(rows):
            if (tx.batch != batch or tx.client != self.client_id or not tx.items
                    or tuple(sorted(set(tx.items))) != tx.items
                    or len(tx.items) != len(tx.utilities)
                    or any(type(v) is not int or v < 0 or v > 2**63-1
                           for v in tx.utilities + (tx.tu,))
                    or tx.tu < sum(tx.utilities)):
                raise ValueError("invalid transaction or wrong batch/client")
            tus.append(tx.tu)
            suffix = sum(tx.utilities)
            for item, iu in zip(tx.items, tx.utilities):
                suffix -= iu
                if item not in blocks:
                    blocks[item] = UtilityBlock()
                blocks[item].add(tid, iu, suffix, tx.tu)
        return BatchBlock(batch, len(tus), sum(tus), tus, blocks)

    def append(self, batch, rows):
        incoming = self._prepare(batch, rows)  # Validate before mutation.
        slot, bit = batch % self.width, 1 << (batch % self.width)
        old = self.slots[slot]
        if old is not None:
            for item, block in old.item_blocks.items():
                entry = self.items[item]
                del entry.blocks[old.batch_id]
                entry.utility -= block.sum_i
                entry.remaining -= block.sum_r
                entry.twu -= block.twu
                entry.physical_mask &= ~bit
                if not entry.blocks:
                    del self.items[item]
            self.total_utility -= old.batch_total_utility
        self.slots[slot] = incoming
        for item, block in incoming.item_blocks.items():
            entry = self.items.setdefault(item, ItemEntry())
            entry.blocks[batch] = block  # Same object, not a second copy.
            entry.utility += block.sum_i
            entry.remaining += block.sum_r
            entry.twu += block.twu
            entry.physical_mask |= bit
        self.total_utility += incoming.batch_total_utility
        self.first = batch if self.first is None else self.first
        self.end = batch
        self.cache.clear()

    def _logical(self, physical):
        offset = self.start % self.width
        return ((physical >> offset) | (physical << (self.width-offset))) & ((1 << self.width)-1)

    def hello(self):
        self._ready()
        return {"client": self.client_id, "version": self.end,
                "start": self.start, "end": self.end, "width": self.width,
                "order": "numeric_item_id_ascending_v1", "items": sorted(self.items),
                "total_utility": self.total_utility}

    def _lists(self, pattern):
        if len(pattern) == 1:
            entry = self.items.get(pattern[0])
            return entry.blocks if entry else {}
        if pattern in self.cache:
            self.cache_hits += 1
            self.cache.move_to_end(pattern)
            return self.cache[pattern]
        left = self._lists(pattern[:-1])
        right = self.items.get(pattern[-1])
        result = {}
        if right:
            for batch, a in left.items():
                b = right.blocks.get(batch)
                if b is None:
                    continue
                self.joins += 1
                out, i, j = UtilityBlock(), 0, 0
                tus = self.slots[batch % self.width].transaction_utility
                while i < len(a.tids) and j < len(b.tids):
                    self.join_comparisons += 1
                    x, y = a.tids[i], b.tids[j]
                    if x == y:
                        # Disjoint prefix + singleton: no prefix subtraction.
                        out.add(x, a.iutils[i]+b.iutils[j], b.rutils[j], tus[x])
                        i += 1
                        j += 1
                    elif x < y:
                        i += 1
                    else:
                        j += 1
                if out.tids:
                    result[batch] = out
        if self.cache_size:
            self.cache[pattern] = result
            while len(self.cache) > self.cache_size:
                self.cache.popitem(last=False)
        return result

    def query(self, pattern):
        self._ready()
        pattern = tuple(pattern)
        if not pattern or tuple(sorted(set(pattern))) != pattern:
            raise ValueError("candidate must be sorted and unique")
        if len(pattern) == 1:
            e = self.items.get(pattern[0])
            iu, ru, twu, mask = ((e.utility, e.remaining, e.twu, self._logical(e.physical_mask))
                                 if e else (0, 0, 0, 0))
        else:
            blocks = self._lists(pattern)
            iu = sum(b.sum_i for b in blocks.values())
            ru = sum(b.sum_r for b in blocks.values())
            twu = sum(b.twu for b in blocks.values())
            mask = sum(1 << (batch-self.start) for batch in blocks)
        return {"pattern": list(pattern), "utility": iu, "remaining": ru,
                "twu": twu, "mask": format(mask, "x")}

    def reply(self, request):
        if (request["version"], request["start"], request["end"], request["order"]) != (
                self.end, self.start, self.end, "numeric_item_id_ascending_v1"):
            raise ValueError("stale window/order request")
        return {"client": self.client_id, "request": request["request"],
                "version": self.end, "start": self.start, "end": self.end,
                "order": request["order"],
                "statistics": [self.query(p) for p in request["patterns"]]}

    def audit(self):
        blocks = [b for b in self.slots if b is not None]
        assert len({b.batch_id for b in blocks}) == len(blocks)
        assert all(max(self.first, self.start) <= b.batch_id <= self.end for b in blocks)
        assert self.total_utility == sum(b.batch_total_utility for b in blocks)
        expected = {}
        for b in blocks:
            assert b.transaction_count == len(b.transaction_utility)
            assert b.batch_total_utility == sum(b.transaction_utility)
            for item, block in b.item_blocks.items():
                expected.setdefault(item, {})[b.batch_id] = block
                assert self.items[item].blocks[b.batch_id] is block
                assert block.sum_i == sum(block.iutils)
                assert block.sum_r == sum(block.rutils)
                assert block.twu == sum(b.transaction_utility[t] for t in block.tids)
        assert set(expected) == set(self.items)
        for item, bs in expected.items():
            e = self.items[item]
            assert e.blocks == bs
            assert e.utility == sum(b.sum_i for b in bs.values())
            assert e.remaining == sum(b.sum_r for b in bs.values())
            assert e.twu == sum(b.twu for b in bs.values())
            assert e.physical_mask == sum(1 << (h % self.width) for h in bs)
        return True
