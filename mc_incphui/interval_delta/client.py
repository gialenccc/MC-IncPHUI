"""Bounded expired-block journal; release only after a successful snapshot commit."""
from collections import OrderedDict
from mc_incphui.stats_only.client import StatisticsClient, pattern_tuple
from mc_incphui.exchange.catalog import BUNDLE_PROTOCOL

RANGE_PROTOCOL = 'overlapping_hour_interval_v1'


class IntervalClient(StatisticsClient):
    def __init__(self, client_id, width=168, cache_size=64, max_span=24, **kwargs):
        super().__init__(client_id, width, cache_size, **kwargs)
        if type(max_span) is not int or max_span < 1:
            raise ValueError('positive journal bound required')
        self.max_span = max_span
        self.base_end = None
        self.expired_journal = OrderedDict()
        self._transition = None
        self.interval_block_queries = 0

    def append(self, batch, rows):
        old = self.slots[batch % self.width] if type(batch) is int else None
        super().append(batch, rows)
        if old is not None:
            self.expired_journal[old.batch_id] = old
            while len(self.expired_journal) > self.max_span:
                self.expired_journal.popitem(last=False)
        self._transition = None

    def acknowledge(self, end):
        if end != self.end:
            raise ValueError('cannot acknowledge a different snapshot')
        self.base_end = end
        self.expired_journal.clear()
        self.expired_block = None
        self._transition = None

    def transition(self):
        if self._transition is not None:
            return self._transition
        base = self.base_end
        span = self.end - base if base is not None else 0
        available = 0 < span < self.width and span <= self.max_span
        added_blocks = []
        deleted_blocks = []
        if available:
            for b in range(base + 1, self.end + 1):
                block = self.slots[b % self.width]
                if block is None or block.batch_id != b:
                    available = False
                    break
                added_blocks.append(block)
            for b in range(base - self.width + 1, self.start):
                block = self.expired_journal.get(b)
                if block is None or block.batch_id != b:
                    available = False
                    break
                deleted_blocks.append(block)
        change = dict(to=self.end, added=[], deleted=[], **{'from': base})
        if available:
            change['added'] = sorted({i for block in added_blocks for i in block.item_blocks})
            change['deleted'] = sorted({i for block in deleted_blocks for i in block.item_blocks})
        self._transition = dict(available=available, span=span, change=change,
                                added=added_blocks, deleted=deleted_blocks)
        return self._transition

    def interval_metadata(self, value):
        transition = self.transition()
        value.update(change=transition['change'],
                     batch_delta=RANGE_PROTOCOL if transition['available'] else 'unavailable',
                     journal_blocks=len(self.expired_journal))
        return value

    def hello(self):
        return self.interval_metadata(super().hello())

    def catalog_hello(self, request):
        return self.interval_metadata(super().catalog_hello(request))

    def query_interval(self, pattern, scope):
        pattern = pattern_tuple(pattern)
        t = self.transition()
        utility = remaining = twu = mask = 0
        for offset, block in enumerate(t[scope]):
            # An item union is only an upper bound. Join within EACH exact block/transaction.
            if any(i not in block.item_blocks for i in pattern):
                continue
            self.interval_block_queries += 1
            value = self.query_batch(pattern, block)
            utility += value['utility']
            remaining += value['remaining']
            twu += value['twu']
            if int(value['mask'], 16):
                mask |= 1 << offset
        return dict(pattern=list(pattern), utility=utility, remaining=remaining, twu=twu,
                    mask=format(mask, 'x'))

    def reply(self, request):
        if 'groups' not in request and request.get('scope') is None:
            return super().reply(request)
        self._ready()
        if (request.get('range_protocol') != RANGE_PROTOCOL
                or tuple(request.get(k) for k in ('version', 'start', 'end', 'order')) != 
                (self.end, self.start, self.end, 'numeric_item_id_ascending_v1')):
            raise ValueError('wrong interval snapshot/protocol')
        hint = request.get('leaf_length')
        if hint is not None and (type(hint) is not int or hint < 1):
            raise ValueError('invalid computation hint')
        patterns = request.get('patterns')
        if not isinstance(patterns, list) or not patterns:
            raise ValueError('nonempty pattern table required')
        parsed = [pattern_tuple(p) for p in patterns]
        if len(set(parsed)) != len(parsed):
            raise ValueError('duplicate patterns')
        bundled = 'groups' in request
        if bundled:
            if request.get('protocol') != BUNDLE_PROTOCOL:
                raise ValueError('wrong bundle envelope')
            groups = request['groups']
            if not isinstance(groups, list) or not groups:
                raise ValueError('empty groups')
        else:
            groups = [dict(scope=request['scope'], indices=list(range(len(parsed))),
                           batch=request.get('batch'), **{'from': request.get('from')})]
        seen = set()
        used = set()
        t = self.transition()
        for group in groups:
            scope = group.get('scope')
            indices = group.get('indices')
            if (scope not in ('full', 'added', 'deleted') or scope in seen
                    or not isinstance(indices, list) or not indices
                    or any(type(i) is not int or not 0 <= i < len(parsed) for i in indices)
                    or len(set(indices)) != len(indices)):
                raise ValueError('invalid interval group')
            seen.add(scope)
            used.update(indices)
            if scope != 'full':
                first = self.base_end + 1 if scope == 'added' and self.base_end is not None else self.start - t['span']
                if (not t['available'] or group.get('from') != self.base_end
                        or group.get('batch') != first):
                    raise ValueError('incomplete/stale interval journal')
        if used != set(range(len(parsed))):
            raise ValueError('unused pattern table entry')
        before = self._leaf_length
        self._leaf_length = hint
        try:
            replies = []
            for group in groups:
                scope = group['scope']
                statistics = []
                for index in group['indices']:
                    value = self.query(parsed[index]) if scope == 'full' else self.query_interval(parsed[index], scope)
                    statistics.append(dict(index=index, **{k: value[k] for k in ('utility', 'remaining', 'twu', 'mask')}))
                value = dict(scope=scope, statistics=statistics)
                if scope != 'full':
                    value.update(batch=group['batch'], **{'from': group['from']})
                replies.append(value)
        finally:
            self._leaf_length = before
        result = {k: request[k] for k in ('request', 'version', 'start', 'end', 'order')}
        result['client'] = self.client_id
        if bundled:
            result.update(protocol=BUNDLE_PROTOCOL, groups=replies)
        else:
            result.update(scope=request['scope'], batch=request['batch'], **{'from': request['from']})
            result['statistics'] = [dict(pattern=list(parsed[v['index']]),
                **{k: v[k] for k in ('utility', 'remaining', 'twu', 'mask')}) for v in replies[0]['statistics']]
        return result
