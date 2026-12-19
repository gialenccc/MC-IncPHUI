"""SOHUPDS+-inspired per-hour change flags and selective local list retention."""
from collections import OrderedDict
from uuid import uuid4
from mc_incphui.client import ListClient


class FlagClient(ListClient):
    def __init__(self, client_id, width=168, cache_size=64):
        super().__init__(client_id, width, cache_size)
        self.instance = uuid4().hex  # Restart under same client ID must invalidate server reuse.
        self.change = None
        self.retained_lists = 0

    def append(self, batch, rows):
        rows = tuple(rows)
        previous = self.end
        old = self.slots[batch % self.width] if type(batch) is int else None
        added = {i for tx in rows for i in tx.items}
        deleted = set(old.item_blocks) if old is not None else set()
        dirty = added | deleted
        retained = OrderedDict((p, blocks) for p, blocks in self.cache.items() if p[0] not in dirty)
        super().append(batch, rows)  # Invalid input leaves cache/flags unmodified.
        self.cache = retained
        self.retained_lists = len(retained)
        self.change = {"from": previous, "to": batch,
                       "added": sorted(added), "deleted": sorted(deleted)}

    def hello(self):
        result = super().hello()
        result.update(instance=self.instance, change=self.change)
        return result
