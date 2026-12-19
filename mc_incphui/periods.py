"""Batch-time periodicity, with PHM boundary convention."""
from dataclasses import dataclass
import math


@dataclass(frozen=True)
class Periods:
    support: int
    min_period: float
    max_period: int
    average_period: float


def summarize(bitmap, width):
    if width < 1 or bitmap < 0 or bitmap.bit_length() > width:
        raise ValueError("invalid aligned time bitmap")
    previous = count = maximum = 0
    minimum = math.inf
    while bitmap:
        low = bitmap & -bitmap
        position = low.bit_length()
        gap = position - previous
        if count:
            minimum = min(minimum, gap)
        maximum = max(maximum, gap)
        count += 1
        previous = position
        bitmap ^= low
    return Periods(count, minimum, max(maximum, width - previous), width / (count + 1))


@dataclass(frozen=True)
class Constraints:
    min_utility: int
    max_period: int
    min_period: int = 0
    min_average: float = 0
    max_average: float = float("inf")
    max_length: int = 3

    def __post_init__(self):
        if (self.min_utility <= 0 or self.max_period <= 0 or self.min_period < 0
                or self.min_average < 0 or self.max_average < self.min_average or self.max_length < 1):
            raise ValueError("invalid mining thresholds")

    def accepts(self, utility, periods):
        return (utility >= self.min_utility and periods.support > 0
                and periods.max_period <= self.max_period and periods.min_period >= self.min_period
                and self.min_average <= periods.average_period <= self.max_average)

    def periodic_branch_ok(self, periods):
        # Only maximum period / upper average are safe whole-subtree conditions.
        return periods.support > 0 and periods.max_period <= self.max_period and periods.average_period <= self.max_average
