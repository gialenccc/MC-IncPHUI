"""Shared wire encoding and candidate statistics aggregation."""
from dataclasses import dataclass
import json


def wire(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode("utf-8")


@dataclass
class PatternEntry:
    utility: int = 0
    remaining: int = 0
    twu: int = 0
    mask: int = 0
    received: int = 0


class Aggregator:
    def __init__(self, participants, width):
        self.positions = {c: i for i, c in enumerate(participants)}
        self.expected = (1 << len(participants))-1
        self.width = width

    def add(self, entry, client, stat):
        bit = 1 << self.positions[client]
        if entry.received & bit:
            raise ValueError("duplicate reply: immutable snapshot permits one contribution")
        iu, ru, twu = (stat[k] for k in ("utility", "remaining", "twu"))
        mask = int(stat["mask"], 16)
        if (any(type(v) is not int or v < 0 for v in (iu, ru, twu))
                or mask < 0 or mask.bit_length() > self.width
                or iu + ru > twu or (not mask and (iu or ru or twu))):
            raise ValueError("invalid client statistics")
        entry.utility += iu
        entry.remaining += ru
        entry.twu += twu
        entry.mask |= mask
        entry.received |= bit

    def complete(self, entry):
        if entry.received != self.expected:
            raise ValueError("missing reply is not a zero contribution")
