"""Bounded snapshot cache; align exact occurrence masks by a validated hour span."""
from collections import OrderedDict
from dataclasses import replace


class SnapshotCache:
    def __init__(self, previous_clean, previous_residents, capacity, policy, dirty_roots=(), shift=1):
        if policy not in ('snapshot_lru', 'resident_first'):
            raise ValueError('unknown admission policy')
        self.previous = previous_clean
        if type(shift) is not int or shift < 1:
            raise ValueError('positive shift required')
        self.shift = shift
        self.dirty = dirty_roots
        self.residents = previous_residents
        self.capacity = capacity
        self.policy = policy
        self.probation = OrderedDict()
        self.protected = OrderedDict()
        self.evictions = self.admissions = self.aligned = self.carried = 0

    def __len__(self):
        return len(self.probation)+len(self.protected)

    def __contains__(self, p):
        return p in self.probation or p in self.protected or (p[0] not in self.dirty and p in self.previous)

    def align(self, p):
        if p[0] in self.dirty:
            raise KeyError(p)
        old = self.previous[p]
        if old.mask&((1<<self.shift)-1):
            raise ValueError('clean candidate has an expired occurrence')
        self.aligned += 1
        return replace(old, mask=old.mask>>self.shift)

    def __getitem__(self, p):
        if p in self.protected:
            return self.protected[p]
        if p in self.probation:
            return self.probation[p]
        return self.align(p)

    def __setitem__(self, p, entry):
        if not self.capacity:
            return
        target = self.protected if self.policy == 'resident_first' and p in self.residents else self.probation
        if p not in target:
            self.admissions += 1
        target[p] = entry
        target.move_to_end(p)
        while len(self) > self.capacity:
            self.popitem(last=False)

    def move_to_end(self, p):
        if p in self.protected:
            self.protected.move_to_end(p)
        elif p in self.probation:
            self.probation.move_to_end(p)

    def popitem(self, last=False):
        self.evictions += 1
        return (self.probation if self.probation else self.protected).popitem(last=last)

    def finalize(self):
        # Keep unvisited clean entries only in unused space, oldest before visited.
        # Dirty unvisited entries are absent from previous and must not carry over.
        carry = []
        free = self.capacity-len(self)
        if free:
            for p in reversed(self.previous):
                if p[0] in self.dirty or p in self.protected or p in self.probation:
                    continue
                carry.append((p, self.align(p)))
                self.carried += 1
                if len(carry) == free:
                    break
        if not self.probation:
            result = self.protected
        elif not self.protected:
            result = self.probation
        else:
            self.probation.update(self.protected)
            self.protected.clear()
            result = self.probation
        for p, entry in carry:
            result[p] = entry
            result.move_to_end(p, last=False)
        assert len(result) <= self.capacity
        return result
