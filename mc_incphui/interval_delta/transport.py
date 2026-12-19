"""Same JSON bundle envelope, with explicit interval protocol and start batch."""
from mc_incphui.stats_only.transport import StatisticsTransport
from .client import RANGE_PROTOCOL


class IntervalTransport(StatisticsTransport):
    def header(self):
        value = super().header()
        value['range_protocol'] = RANGE_PROTOCOL
        return value

    def delta_header(self, scope):
        span = self.h['end'] - self.previous['end']
        return dict(batch=self.previous['end'] + 1 if scope == 'added' else self.h['start'] - span,
                    **{'from': self.previous['end']})
