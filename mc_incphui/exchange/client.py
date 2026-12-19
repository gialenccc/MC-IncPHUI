"""Exchange-compatible client: stateless catalog replies and scoped bundles."""
from mc_incphui.batch_delta.client import DeltaClient
from .catalog import CATALOG_PROTOCOL, BUNDLE_PROTOCOL


class ExchangeClient(DeltaClient):
    def __init__(self, client_id, width=168, cache_size=64):
        super().__init__(client_id, width, cache_size)
        self.catalog_change = None

    def append(self, batch, rows):
        rows = tuple(rows)
        previous = self.end
        old = self.slots[batch%self.width] if type(batch) is int else None
        affected = {i for t in rows for i in t.items}
        if old is not None:
            affected.update(old.item_blocks)
        before = {i for i in affected if i in self.items}
        super().append(batch, rows)  # Invalid appends leave catalog state untouched.
        after = {i for i in affected if i in self.items}
        self.catalog_change = dict(to=batch, added=sorted(after-before), removed=sorted(before-after),
                                 **{'from':previous})

    def hello(self):
        value = super().hello()
        value.update(catalog_protocol=CATALOG_PROTOCOL, bundle_protocol=BUNDLE_PROTOCOL,
                     catalog=dict(mode='full', to=self.end, size=len(self.items)))
        return value

    def catalog_hello(self, request):
        self._ready()
        change = self.catalog_change
        if (not isinstance(request, dict) or not change
                or request.get('instance') != self.instance or request.get('width') != self.width
                or request.get('order') != 'numeric_item_id_ascending_v1'
                or request.get('catalog_from') != change['from'] or change['to'] != self.end):
            return self.hello()  # Restart, skipped hour or absent base needs full resync.
        return dict(client=self.client_id, version=self.end, start=self.start, end=self.end, width=self.width,
            order='numeric_item_id_ascending_v1', total_utility=self.total_utility,
            instance=self.instance, change=self.change, batch_delta='single_completed_transition_v1',
            catalog_protocol=CATALOG_PROTOCOL, bundle_protocol=BUNDLE_PROTOCOL,
            catalog=dict(mode='delta', size=len(self.items), **change))

    def reply(self, request):
        if 'groups' not in request:
            return super().reply(request)
        self._ready()
        if (request.get('protocol') != BUNDLE_PROTOCOL
                or tuple(request.get(k) for k in ('version', 'start', 'end', 'order')) != 
                   (self.end, self.start, self.end, 'numeric_item_id_ascending_v1')):
            raise ValueError('wrong bundle protocol/window')
        patterns = request.get('patterns')
        groups = request['groups']
        if not isinstance(patterns, list) or not patterns or not isinstance(groups, list) or not groups:
            raise ValueError('empty/invalid bundled queries')
        parsed = []
        for p in patterns:
            if (not isinstance(p, list) or not p or any(type(i) is not int for i in p)
                    or p != sorted(set(p))):raise ValueError('invalid bundle pattern table')
            parsed.append(tuple(p))
        if len(set(parsed)) != len(parsed):
            raise ValueError('duplicate bundle pattern table entry')
        seen_scopes = set()
        used = set()
        for group in groups:
            scope = group.get('scope')
            indices = group.get('indices')
            if (scope not in ('full', 'added', 'deleted') or scope in seen_scopes
                    or not isinstance(indices, list) or not indices
                    or any(type(i) is not int or not 0 <= i < len(patterns) for i in indices)
                    or len(set(indices)) != len(indices)):
                raise ValueError('invalid bundle group/indices')
            if scope != 'full' and (not self.change or group.get('from') != self.change['from']
                    or group.get('batch') != (self.end if scope == 'added' else self.start-1)):
                raise ValueError('wrong bundle delta transition')
            seen_scopes.add(scope)
            used.update(indices)
        if used != set(range(len(patterns))):
            raise ValueError('unused bundle pattern entries')
        replies = []
        for group in groups:
            scope = group['scope']
            indices = group['indices']
            inner = {k:request[k] for k in ('request', 'version', 'start', 'end', 'order')}
            inner['patterns'] = [patterns[i] for i in indices]
            if scope != 'full':
                inner.update(scope=scope, batch=group['batch'], **{'from':group['from']})
            response = super().reply(inner)
            result = dict(scope=scope, statistics=[])
            if scope != 'full':
                result.update(batch=group['batch'], **{'from':group['from']})
            for index, stat in zip(indices, response['statistics']):
                result['statistics'].append(dict(index=index, **{k:stat[k] for k in ('utility', 'remaining', 'twu', 'mask')}))
            replies.append(result)
        return dict(client=self.client_id, request=request['request'], version=self.end, start=self.start,
                    end=self.end, order=request['order'], protocol=BUNDLE_PROTOCOL, groups=replies)
