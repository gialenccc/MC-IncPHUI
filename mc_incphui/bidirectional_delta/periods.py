"""Bounded, window-local memoization of exact PHM summaries.

The key is the FULL aligned occurrence bitmap, not pattern identity or output
membership. Boundary shifts therefore cannot reuse an obsolete period value.
"""
from mc_incphui.common import summarize


class PeriodMemo:
    def __init__(self, width, capacity=16384):
        if width < 1 or capacity < 0:
            raise ValueError('invalid period memo dimensions')
        self.width = width
        self.capacity = capacity
        self.cache = {}
        self.calls = 0
        self.hits = 0

    def __call__(self, mask):
        self.calls += 1
        value = self.cache.get(mask)
        if value is not None:
            self.hits += 1
            return value
        value = summarize(mask, self.width)
        if len(self.cache) < self.capacity:
            self.cache[mask] = value
        return value
