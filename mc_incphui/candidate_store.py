"""Byte-budgeted OrderedDict cache for candidate statistics."""

from collections import OrderedDict
from sys import getsizeof

from mc_incphui.server import PatternEntry


OBJECT_FIELDS = getsizeof(dict(vars(PatternEntry())))


class CandidateStore:
    def __init__(self, capacity, budget, compact=False):
        if capacity < 0 or budget < 0:
            raise ValueError("negative candidate cache limit")
        self.capacity = capacity
        self.budget = budget
        self.compact = compact
        self.values = OrderedDict()
        self.payload = 0
        self.peak_bytes = 0
        self.evictions = 0

    def __len__(self):
        return len(self.values)

    @property
    def charged_bytes(self):
        return getsizeof(self.values) + self.payload if self.values else 0

    def _charge(self, pattern, value):
        fields = value if self.compact else vars(value).values()
        return (getsizeof(pattern) + sum(map(getsizeof, pattern)) + getsizeof(value)
                + (0 if self.compact else OBJECT_FIELDS) + sum(map(getsizeof, fields)))

    def get(self, pattern, touch=False):
        value = self.values.get(pattern)
        if value is not None:
            if touch:
                self.values.move_to_end(pattern)
            return PatternEntry(*value) if self.compact else value
        return None

    def items(self):
        if self.compact:
            return ((pattern, PatternEntry(*value)) for pattern, value in self.values.items())
        return self.values.items()

    def put(self, pattern, entry):
        if not self.capacity or not self.budget:
            return
        value = ((entry.utility, entry.remaining, entry.twu, entry.mask)
                 if self.compact else entry)
        charge = self._charge(pattern, value)
        if charge + 384 > self.budget:
            # An oversized entry should not evict useful residents.
            return
        old = self.values.get(pattern)
        if old is not None:
            self.payload -= self._charge(pattern, old)
        self.values[pattern] = value
        self.values.move_to_end(pattern)
        self.payload += charge
        while self.values and (len(self.values) > self.capacity or self.charged_bytes > self.budget):
            key, evicted = self.values.popitem(last=False)
            self.payload -= self._charge(key, evicted)
            self.evictions += 1
        if not self.values:
            self.values.clear()
        self.peak_bytes = max(self.peak_bytes, self.charged_bytes)
