"""Optional computation hint; all comparison methods send identical packets."""
from mc_incphui.exchange.transport import ExchangeTransport


class StatisticsTransport(ExchangeTransport):
    def __init__(self, *args, leaf_length, **kwargs):
        super().__init__(*args, **kwargs)
        self.leaf_length = leaf_length

    def header(self):
        header = super().header()
        header['leaf_length'] = self.leaf_length
        return header
