"""Exact maximum-gap decision with PHM window-boundary conventions.

Bit p-1 denotes occurrence at position p in [1,width]. The first gap is p1,
the last is width-pk. Empty occurrence sets are always rejected. No support,
minimum or average periodicity is computed by this decision function.
"""


def max_gap_ok(mask, width, maximum):
    if width < 1 or mask < 0 or mask.bit_length() > width or not maximum > 0:
        raise ValueError('invalid maximum-gap input')
    if not mask:
        return False
    if maximum >= width:
        return True
    # Tail and head checks can reject without scanning internal occurrences.
    if width-mask.bit_length() > maximum:
        return False
    low = mask & -mask
    previous = low.bit_length()
    if previous > maximum:
        return False
    mask ^= low
    while mask:
        low = mask & -mask
        position = low.bit_length()
        if position-previous > maximum:
            return False
        previous = position
        mask ^= low
    return True


class MaxGapGate:
    """Optional bounded memo, with exactly the old first-fill admission policy."""
    def __init__(self, width, maximum, capacity=0):
        if width < 1 or not maximum > 0 or capacity < 0:
            raise ValueError('invalid maximum-gap gate dimensions')
        self.width, self.maximum, self.capacity = width, maximum, capacity
        self.cache = {}
        self.calls = self.hits = 0

    def __call__(self, mask):
        self.calls += 1
        if self.capacity:
            value = self.cache.get(mask)
            if value is not None:
                self.hits += 1
                return value
        value = max_gap_ok(mask, self.width, self.maximum)
        if len(self.cache) < self.capacity:
            self.cache[mask] = value
        return value
