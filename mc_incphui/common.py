"""Shared transaction model and periodicity definitions."""
from dataclasses import dataclass
from mc_incphui.periods import Constraints, summarize


@dataclass(frozen=True)
class Transaction:
    tid: int
    batch: int
    client: int
    items: tuple
    utilities: tuple
    tu: int
