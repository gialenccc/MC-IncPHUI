"""Exact zero routing and bounded mixed-scope JSON query packets."""
import json
from mc_incphui.server import PatternEntry, wire
from .catalog import BUNDLE_PROTOCOL


class ExchangeTransport:
    def __init__(self, clients, hellos, header, previous, catalogs, flags, metrics, full_agg, delta_agg,
                 query_batch_size=128, routing=True, full_routing=True, bundle=True):
        self.clients = clients
        self.hellos = {h['client']:h for h in hellos}
        self.h = header
        self.previous = previous
        self.catalogs = catalogs
        self.flags = flags
        self.m = metrics
        self.aggs = {'full':full_agg, 'added':delta_agg, 'deleted':delta_agg}
        self.size = query_batch_size
        self.routing = routing
        self.full_routing = full_routing
        self.bundle = bundle
        self.task = 0

    def header(self):
        return {k:self.h[k] for k in ('version', 'start', 'end', 'order')}

    def delta_header(self, scope):
        return dict(batch=self.h['end'] if scope == 'added' else self.h['start']-1,
                    **{'from':self.previous['end']})

    def send(self, client, request, queries, full_queries):
        down = wire(request)
        self.m['bytes_down'] += len(down)
        self.m['messages_down'] += 1
        encoded = wire(client.reply(json.loads(down)))
        self.m['bytes_up'] += len(encoded)
        self.m['messages_up'] += 1
        self.m['client_queries'] += queries
        self.m['full_client_queries'] += full_queries
        self.m['delta_client_queries'] += queries-full_queries
        response = json.loads(encoded)
        if (response.get('client') != client.client_id or response.get('request') != request['request']
                or any(response.get(k) != request[k] for k in ('version', 'start', 'end', 'order'))):
            raise ValueError('wrong query reply identity/window')
        return response

    def single_packet(self, client, scope, patterns, records):
        self.task += 1
        request = self.header()
        request.update(request=self.task, patterns=[list(p) for p in patterns])
        if scope != 'full':
            request.update(scope=scope, **self.delta_header(scope))
        self.m['encoded_patterns'] += len(patterns)
        response = self.send(client, request, len(patterns), len(patterns) if scope == 'full' else 0)
        if scope != 'full' and any(response.get(k) != request[k] for k in ('scope', 'batch', 'from')):
            raise ValueError('wrong single-scope delta reply')
        seen = set()
        expected = set(patterns)
        for stat in response['statistics']:
            p = tuple(stat['pattern'])
            if p not in expected or p in seen:
                raise ValueError('unexpected/duplicate candidate reply')
            seen.add(p)
            self.aggs[scope].add(records[scope][p], client.client_id, stat)
        if seen != expected:
            raise ValueError('missing single-scope candidate reply')

    def bundle_packet(self, client, units, records):
        self.task += 1
        table = []
        indices = {}
        groups = {}
        for scope, p in units:
            if p not in indices:
                indices[p] = len(table)
                table.append(p)
            if scope not in groups:
                groups[scope] = dict(scope=scope, indices=[])
                if scope != 'full':
                    groups[scope].update(self.delta_header(scope))
            groups[scope]['indices'].append(indices[p])
        request = self.header()
        request.update(request=self.task, protocol=BUNDLE_PROTOCOL,
                       patterns=[list(p) for p in table], groups=list(groups.values()))
        self.m['bundle_requests'] += 1
        self.m['bundle_groups'] += len(groups)
        self.m['bundle_max_queries'] = max(self.m['bundle_max_queries'], len(units))
        self.m['encoded_patterns'] += len(table)
        response = self.send(client, request, len(units), sum(scope == 'full' for scope, p in units))
        if response.get('protocol') != BUNDLE_PROTOCOL:
            raise ValueError('wrong bundle reply protocol')
        seen_scopes = set()
        for group in response['groups']:
            scope = group.get('scope')
            if scope not in groups or scope in seen_scopes:
                raise ValueError('unexpected/duplicate bundle scope')
            seen_scopes.add(scope)
            expected = groups[scope]
            if scope != 'full' and any(group.get(k) != expected[k] for k in ('batch', 'from')):
                raise ValueError('wrong bundled delta scope/version')
            seen = set()
            wanted = set(expected['indices'])
            for stat in group['statistics']:
                index = stat.get('index')
                if type(index) is not int or index not in wanted or index in seen:
                    raise ValueError('unexpected/duplicate bundle candidate index')
                seen.add(index)
                self.aggs[scope].add(records[scope][table[index]], client.client_id, stat)
            if seen != wanted:
                raise ValueError('missing bundle candidate')
        if seen_scopes != set(groups):
            raise ValueError('missing bundle scope')

    def fetch_many(self, groups):
        records = {scope:{p:PatternEntry() for p in patterns} for scope, patterns in groups.items()}
        if not any(groups.values()):
            return records
        for client in self.clients:
            local = {}
            for scope, patterns in groups.items():
                if not patterns:
                    local[scope] = []
                    continue
                if scope == 'full':
                    flags = self.catalogs[client.client_id]['items']
                    route = self.full_routing
                else:
                    flags = self.flags[client.client_id][scope]
                    route = self.routing
                selected = []
                for p in patterns:
                    if route and any(i not in flags for i in p):
                        self.aggs[scope].add(records[scope][p], client.client_id,
                                             dict(utility=0, remaining=0, twu=0, mask='0'))
                        self.m['routed_full_zeros' if scope == 'full' else 'routed_zero_contributions'] += 1
                    else:
                        selected.append(p)
                local[scope] = selected
            if not any(local.values()):
                continue
            if self.bundle and self.hellos[client.client_id].get('bundle_protocol') == BUNDLE_PROTOCOL:
                units = [('full', p) for p in local['full']]
                adds, dels = set(local['added']), set(local['deleted'])
                # Adjacent add/delete units for one pattern share its packet table entry.
                for p in dict.fromkeys(local['added']+local['deleted']):
                    if p in adds:
                        units.append(('added', p))
                    if p in dels:
                        units.append(('deleted', p))
                for offset in range(0, len(units), self.size):
                    self.bundle_packet(client, units[offset:offset+self.size], records)
            else:
                for scope, patterns in local.items():
                    for offset in range(0, len(patterns), self.size):
                        self.single_packet(client, scope, patterns[offset:offset+self.size], records)
        for scope, values in records.items():
            for entry in values.values():
                self.aggs[scope].complete(entry)
        return records
