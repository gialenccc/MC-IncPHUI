"""Keep one expired batch until the next append; answer snapshot-scoped deltas."""
from mc_incphui.branch_reuse.client import FlagClient
from mc_incphui.client import UtilityBlock


class DeltaClient(FlagClient):
    def __init__(self, client_id, width=168, cache_size=64):
        super().__init__(client_id, width, cache_size)
        self.expired_block = None
        self.delta_queries = self.delta_joins = self.delta_comparisons = 0

    def append(self, batch, rows):
        expired = self.slots[batch % self.width] if type(batch) is int else None
        super().append(batch, rows)
        self.expired_block = expired  # Assign only after validation/update succeeds.

    def hello(self):
        value = super().hello()
        value["batch_delta"] = "single_completed_transition_v1"
        return value

    def query_batch(self, pattern, block):
        pattern = tuple(pattern)
        if not pattern or tuple(sorted(set(pattern))) != pattern:
            raise ValueError("candidate must be sorted and unique")
        self.delta_queries += 1
        current = block.item_blocks.get(pattern[0]) if block is not None else None
        for item in pattern[1:]:
            other = block.item_blocks.get(item) if block is not None else None
            if current is None or other is None:
                current = None
                break
            self.delta_joins += 1
            out, i, j = UtilityBlock(), 0, 0
            while i < len(current.tids) and j < len(other.tids):
                self.delta_comparisons += 1
                left, right = current.tids[i], other.tids[j]
                if left == right:
                    out.add(left, current.iutils[i]+other.iutils[j], other.rutils[j],
                            block.transaction_utility[left])
                    i += 1
                    j += 1
                elif left < right:
                    i += 1
                else:
                    j += 1
            current = out if out.tids else None
        return dict(pattern=list(pattern), utility=current.sum_i if current else 0,
                    remaining=current.sum_r if current else 0, twu=current.twu if current else 0,
                    mask="1" if current and current.tids else "0")

    def reply(self, request):
        scope = request.get("scope")
        if scope is None:
            return super().reply(request)
        self._ready()
        if (scope not in ("added", "deleted") or not self.change
                or request["version"] != self.end or request["end"] != self.end
                or request["start"] != self.start
                or request["order"] != "numeric_item_id_ascending_v1"
                or request["from"] != self.change["from"]):
            raise ValueError("delta query must match the retained completed transition")
        batch = self.end if scope == "added" else self.start-1
        if request["batch"] != batch:
            raise ValueError("wrong delta batch")
        block = self.slots[self.end % self.width] if scope == "added" else self.expired_block
        if block is None or block.batch_id != batch:
            raise ValueError("requested batch is not retained")
        return dict(client=self.client_id, request=request["request"], version=self.end,
                    start=self.start, end=self.end, order=request["order"], scope=scope,
                    batch=batch, **{"from": self.change["from"]},
                    statistics=[self.query_batch(p, block) for p in request["patterns"]])
