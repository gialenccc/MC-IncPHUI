"""Aggregate terminal queries without materializing their utility lists."""
from mc_incphui.exchange.client import ExchangeClient


def pattern_tuple(pattern):
    pattern = tuple(pattern)
    if not pattern or tuple(sorted(set(pattern))) != pattern:
        raise ValueError('candidate must be sorted and unique')
    return pattern


def pair_statistics(left, right, transaction_utility):
    """Same two-pointer join, with scalar sums rather than output arrays."""
    i = j = utility = remaining = twu = matches = comparisons = 0
    at, bt = left.tids, right.tids
    while i < len(at) and j < len(bt):
        comparisons += 1
        x, y = at[i], bt[j]
        if x == y:
            utility += left.iutils[i]+right.iutils[j]
            remaining += right.rutils[j]
            twu += transaction_utility[x]
            matches += 1
            i += 1
            j += 1
        elif x < y:
            i += 1
        else:
            j += 1
    return utility, remaining, twu, matches, comparisons


def multi_statistics(blocks, transaction_utility):
    """Intersect singleton TID arrays, anchored on the shortest input list.

    The RU source is always the LAST item in canonical item order, regardless
    of which singleton is the anchor. No intermediate prefix list is built.
    """
    anchor = min(range(len(blocks)), key=lambda i:len(blocks[i].tids))
    others = [i for i in range(len(blocks)) if i != anchor]
    positions = [0]*len(blocks)
    utility = remaining = twu = matches = comparisons = 0
    for anchor_position, tid in enumerate(blocks[anchor].tids):
        positions[anchor] = anchor_position
        match = True
        for index in others:
            tids = blocks[index].tids
            position = positions[index]
            while position < len(tids):
                comparisons += 1
                if tids[position] >= tid:
                    break
                position += 1
            positions[index] = position
            if position == len(tids):
                return utility, remaining, twu, matches, comparisons
            if tids[position] != tid:
                match = False
                break
        if match:
            utility += sum(block.iutils[positions[i]] for i, block in enumerate(blocks))
            remaining += blocks[-1].rutils[positions[-1]]
            twu += transaction_utility[tid]
            matches += 1
    return utility, remaining, twu, matches, comparisons


class StatisticsClient(ExchangeClient):
    def __init__(self, client_id, width=168, cache_size=64, stream_full=True, stream_delta=True):
        super().__init__(client_id, width, cache_size)
        self.stream_full, self.stream_delta = stream_full, stream_delta
        self._leaf_length = None
        self.stream_full_queries = self.stream_full_rows = self.stream_full_cache_reuses = 0
        self.stream_delta_queries = self.stream_delta_rows = 0

    def reply(self, request):
        hint = request.get('leaf_length')
        if hint is not None and (type(hint) is not int or hint < 1):
            raise ValueError('invalid terminal-length computation hint')
        before = self._leaf_length
        self._leaf_length = hint
        try:
            return super().reply(request)
        finally:self._leaf_length = before

    def query(self, pattern):
        pattern = tuple(pattern)
        if (self.stream_full and self._leaf_length is not None
                and len(pattern) >= max(2, self._leaf_length)):
            return self.query_statistics(pattern)
        return super().query(pattern)

    def query_statistics(self, pattern):
        self._ready()
        pattern = pattern_tuple(pattern)
        if len(pattern) == 1:
            return super().query(pattern)
        if pattern in self.cache:
            self.stream_full_cache_reuses += 1
            return super().query(pattern)
        self.stream_full_queries += 1
        utility = remaining = twu = mask = rows = 0
        if all(i in self.items for i in pattern):
            # Prefix lists remain materialized/cached for their descendants.
            left = self._lists(pattern[:-1])
            right = self.items[pattern[-1]]
            for batch, a in left.items():
                b = right.blocks.get(batch)
                if b is None:
                    continue
                self.joins += 1
                iu, ru, tu, count, comparisons = pair_statistics(
                    a, b, self.slots[batch%self.width].transaction_utility)
                self.join_comparisons += comparisons
                utility += iu
                remaining += ru
                twu += tu
                rows += count
                if count:
                    mask |= 1<<(batch-self.start)
        self.stream_full_rows += rows
        return dict(pattern=list(pattern), utility=utility, remaining=remaining, twu=twu, mask=format(mask, 'x'))

    def query_batch(self, pattern, block):
        if not self.stream_delta:
            return super().query_batch(pattern, block)
        pattern = pattern_tuple(pattern)
        if len(pattern) == 1:
            return super().query_batch(pattern, block)
        self.delta_queries += 1
        self.stream_delta_queries += 1
        blocks = [block.item_blocks.get(i) for i in pattern] if block is not None else []
        if not blocks or any(b is None for b in blocks):
            return dict(pattern=list(pattern), utility=0, remaining=0, twu=0, mask='0')
        self.delta_joins += len(blocks)-1
        function = pair_statistics if len(blocks) == 2 else multi_statistics
        if len(blocks) == 2:
            values = function(blocks[0], blocks[1], block.transaction_utility)
        else:
            values = function(blocks, block.transaction_utility)
        utility, remaining, twu, count, comparisons = values
        self.delta_comparisons += comparisons
        self.stream_delta_rows += count
        return dict(pattern=list(pattern), utility=utility, remaining=remaining, twu=twu,
                    mask='1' if count else '0')
