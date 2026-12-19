# -*- coding: utf-8 -*-
"""Multi-hour overlapping-window deltas; immutable old cache and exact interval masks.

Extends the snapshot server with multi-hour interval deltas.
"""
from collections import OrderedDict
from dataclasses import replace
import json
import time
from mc_incphui.common import summarize
from mc_incphui.server import PatternEntry, Aggregator, wire
from mc_incphui.branch_reuse.server import BranchServer
from mc_incphui.bidirectional_delta.periods import PeriodMemo
from mc_incphui.bounded_gap.periods import MaxGapGate
from mc_incphui.exchange.catalog import decode_catalog, CATALOG_PROTOCOL, BUNDLE_PROTOCOL
from .transport import IntervalTransport as ExchangeTransport
from mc_incphui.extended_study.instrument import TimedTransport
from .cache import SnapshotCache
from .client import RANGE_PROTOCOL


class IntervalServer(BranchServer):
    def __init__(self, cache_capacity=20000, routing=True, fine_grained=True,
                 profile=False, period_cache=True, period_cache_capacity=16384,
                 fast_gap=True, full_routing=True, bundle=True, catalog_delta=True, cache_policy='legacy_lru'):
        super().__init__(cache_capacity, reuse=True)
        if profile:
            raise ValueError('interval server uses uninstrumented timing only')
        if period_cache_capacity < 0:
            raise ValueError("invalid period cache capacity")
        self.routing = routing
        self.fine_grained = fine_grained
        self.profile = profile
        self.period_cache = period_cache
        self.period_cache_capacity = period_cache_capacity
        self.fast_gap = fast_gap
        self.full_routing, self.bundle, self.catalog_delta = full_routing, bundle, catalog_delta
        self.catalogs = {}
        if cache_policy not in ('legacy_lru', 'snapshot_lru', 'resident_first'):
            raise ValueError('unknown cache policy')
        self.cache_policy = cache_policy
        self.observed_patterns = set()

    def mine(self, clients, constraints, candidate_limit=200000, query_batch_size=128,
             *, period_pruning=True):
        if not clients or len({c.client_id for c in clients}) != len(clients):
            raise ValueError("unique nonempty participants required")
        if candidate_limit < 1 or query_batch_size < 1:
            raise ValueError("positive query budgets required")
        begin = time.perf_counter()
        metrics = dict(candidates=0, full_candidates=0, delta_add_candidates=0,
                       delta_delete_candidates=0, delta_both_candidates=0,
                       fine_reused_candidates=0, reused_candidates=0, client_queries=0,
                       full_client_queries=0, delta_client_queries=0, routed_zero_contributions=0,
                       bytes_up=0, bytes_down=0, messages_up=0, messages_down=0,
                       pruned_twu=0, pruned_period=0, pruned_preperiod=0, pruned_reu=0,
                       period_calls=0, period_seconds=0.0, full_fetch_seconds=0.0,
                       delta_fetch_seconds=0.0, profiled=self.profile,
                       full_summary_calls=0, gap_seconds=0.0, routed_full_zeros=0,
                       hello_bytes_up=0, hello_bytes_down=0, catalog_full_replies=0, catalog_delta_replies=0,
                       bundle_requests=0, bundle_groups=0, bundle_max_queries=0, encoded_patterns=0, exchange_seconds=0.0)
        phases = ('catalog_seconds', 'context_flags_seconds', 'cache_alignment_seconds',
            'setup_seconds', 'candidate_dispatch_seconds', 'change_check_seconds',
            'contribution_update_seconds', 'cache_store_seconds', 'singleton_filter_seconds',
            'node_decision_seconds', 'candidate_generation_seconds', 'finalize_seconds')
        for name in phases:
            metrics[name] = 0.0
        metrics.update(cache_evictions=0, cache_admissions=0, cache_alignment_clones=0,
            cache_carry_entries=0, previous_resident_candidates=0, absent_previous_candidates=0,
            previous_unusable_candidates=0, window_eviction_misses=0,
            client_reply_seconds=0.0, query_codec_seconds=0.0)
        stage_started = time.perf_counter() if self.profile else None
        observed_this_window = set() if self.profile else None
        metrics.update(first_seen_candidates=0, seen_before_full_candidates=0)
        hellos = []
        catalogs = {}
        for c in clients:
            previous_catalog = self.catalogs.get(c.client_id)
            if (self.catalog_delta and previous_catalog
                    and previous_catalog.get('catalog_protocol') == CATALOG_PROTOCOL
                    and hasattr(c, 'catalog_hello')):
                req = {k:previous_catalog[k] for k in ('instance', 'width', 'order')}
                req['catalog_from'] = previous_catalog['version']
                down = wire(req)
                metrics['bytes_down'] += len(down)
                metrics['hello_bytes_down'] += len(down)
                metrics['messages_down'] += 1
                encoded = wire(c.catalog_hello(json.loads(down)))
            else:
                encoded = wire(c.hello())
            value = json.loads(encoded)
            if value.get('client') != c.client_id:
                raise ValueError('wrong catalog client')
            metrics['bytes_up'] += len(encoded)
            metrics['hello_bytes_up'] += len(encoded)
            metrics['messages_up'] += 1
            items, state = decode_catalog(value, previous_catalog)
            catalogs[c.client_id] = state
            mode = value.get('catalog', {}).get('mode', 'full')
            metrics['catalog_delta_replies' if mode == 'delta' else 'catalog_full_replies'] += 1
            value['items'] = items  # Reconstructed server-local view, not retransmitted.
            hellos.append(value)
        if self.profile:
            metrics['catalog_seconds'] = time.perf_counter()-stage_started
        stage_started = time.perf_counter() if self.profile else None
        h = hellos[0]
        keys = ("version", "start", "end", "width", "order")
        if any(any(x[k] != h[k] for k in keys) for x in hellos):
            raise ValueError("participants must share one immutable window")
        if h["end"]-h["start"]+1 != h["width"] or h["version"] != h["end"]:
            raise ValueError("invalid window boundaries/version")
        roster = tuple(sorted((x["client"], x.get("instance")) for x in hellos))
        context = dict(start=h["start"], end=h["end"], width=h["width"], order=h["order"], roster=roster)
        previous = self.context
        shift = h['end']-previous['end'] if previous else 1
        consecutive = bool(previous and all(x.get("instance") for x in hellos)
                           and previous["roster"] == roster and previous["width"] == h["width"]
                           and previous["order"] == h["order"] and 0 < shift < h['width']
                           and previous["start"]+shift == h["start"]
                           and all(x.get('batch_delta') == RANGE_PROTOCOL for x in hellos))
        added, deleted, local_flags = set(), set(), {}
        valid = True
        for x in hellos:
            change = x.get("change")
            if (not isinstance(change, dict) or change.get("to") != h["end"]
                    or (previous is not None and change.get("from") != previous["end"])
                    or not isinstance(change.get("added"), list)
                    or not isinstance(change.get("deleted"), list)):
                valid = False
                continue
            a, d = set(change["added"]), set(change["deleted"])
            added |= a
            deleted |= d
            local_flags[x["client"]] = {"added": a, "deleted": d}
        consecutive = consecutive and valid
        delta_capable = consecutive
        dirty = added | deleted
        universe = sorted({i for x in hellos for i in x["items"]})
        roots = set(universe) | dirty
        for a, d in ((False, False), (True, False), (False, True), (True, True)):
            metrics["roots_%d%d" % (a, d)] = sum((i in added) == a and (i in deleted) == d for i in roots)
        metrics["transition_reusable"] = int(consecutive)
        metrics["delta_capable"] = int(delta_capable)
        metrics['interval_span'] = shift if consecutive else 0
        metrics['journal_blocks_before_commit'] = sum(x.get('journal_blocks', 0) for x in hellos)
        if self.profile:
            metrics['context_flags_seconds'] = time.perf_counter()-stage_started
        stage_started = time.perf_counter() if self.profile else None
        cache, pending = OrderedDict(), {}
        if consecutive and self.cache_policy == 'legacy_lru':
            for p, e in self.cache.items():
                if p[0] not in dirty:
                    if e.mask & ((1<<shift)-1):
                        raise ValueError("clean-root flag contradicts expired occurrence")
                    if self.cache_policy == 'legacy_lru':
                        cache[p] = replace(e, mask=e.mask >> shift)
                        metrics['cache_alignment_clones'] += 1
                    else:
                        cache[p] = e
                elif delta_capable:
                    pending[p] = e  # Read-only previous snapshot; update lazily when visited.
        metrics["invalidated_candidates"] = len(self.cache)-len(cache)-len(pending)
        if self.cache_policy != 'legacy_lru':
            old = self.cache if consecutive else {}
            if consecutive:
                if delta_capable:
                    pending = {p:e for p, e in old.items() if p[0] in dirty} if dirty else {}
                    metrics['invalidated_candidates'] = 0
                else:
                    metrics['invalidated_candidates'] = sum(p[0] in dirty for p in old)
            cache = SnapshotCache(old, old, self.capacity, self.cache_policy, dirty, shift=max(1, shift))
        if self.profile:
            metrics['cache_alignment_seconds'] = time.perf_counter()-stage_started
        stage_started = time.perf_counter() if self.profile else None
        agg = Aggregator([c.client_id for c in clients], h["width"])
        delta_agg = Aggregator([c.client_id for c in clients], shift if consecutive else 1)
        counters_before = [(c.joins, c.join_comparisons, c.cache_hits,
                            getattr(c, "delta_queries", 0), getattr(c, "delta_joins", 0),
                            getattr(c, "delta_comparisons", 0)) for c in clients]
        task, results = 0, {}
        # A new memo per window also bounds memory and avoids epoch bookkeeping.
        period_memo = PeriodMemo(h["width"], self.period_cache_capacity) if self.period_cache else None
        fast_gap = (self.fast_gap and constraints.min_period == 0 and constraints.min_average == 0
                  and constraints.max_average == float('inf'))
        metrics['fast_gap_active'] = int(fast_gap)
        gap_gate = (MaxGapGate(h['width'], constraints.max_period,
                            self.period_cache_capacity if self.period_cache else 0) if fast_gap else None)

        def store(p, entry):
            if self.capacity:
                if self.cache_policy == 'legacy_lru':
                    if p not in cache:
                        metrics['cache_admissions'] += 1
                    cache[p] = entry
                    cache.move_to_end(p)
                    while len(cache) > self.capacity:
                        cache.popitem(last=False)
                        metrics['cache_evictions'] += 1
                else:
                    cache[p] = entry

        transport_class = TimedTransport if self.profile else ExchangeTransport
        transport = transport_class(clients, hellos, h, previous, catalogs, local_flags, metrics, agg, delta_agg,
            query_batch_size=query_batch_size, routing=self.routing, full_routing=self.full_routing, bundle=self.bundle,
            leaf_length=constraints.max_length)

        if self.profile:
            metrics['setup_seconds'] = time.perf_counter()-stage_started

        def period_stats(mask):
            metrics['full_summary_calls'] += 1
            if not self.profile:
                return period_memo(mask) if period_memo is not None else summarize(mask, h["width"])
            started = time.perf_counter()
            result = period_memo(mask) if period_memo is not None else summarize(mask, h["width"])
            metrics["period_calls"] += 1
            metrics["period_seconds"] += time.perf_counter()-started
            return result

        def periodic_ok(mask):
            if not fast_gap:
                return constraints.periodic_branch_ok(period_stats(mask))
            if not self.profile:
                return gap_gate(mask)
            started = time.perf_counter()
            result = gap_gate(mask)
            metrics['gap_seconds'] += time.perf_counter()-started
            return result

        def may_change_raw(p, scope):
            # A union across clients can contain every item while no one client
            # contains them all. Check each client separately. Positive flags
            # remain an upper bound: exact same-transaction joins are mandatory.
            if self.fine_grained:
                return any(all(i in flags[scope] for i in p) for flags in local_flags.values())
            return p[0] in (added if scope == "added" else deleted)

        def may_change(p, scope):
            if not self.profile:
                return may_change_raw(p, scope)
            started = time.perf_counter()
            value = may_change_raw(p, scope)
            metrics['change_check_seconds'] += time.perf_counter()-started
            return value

        def evaluate(patterns):
            dispatch_started = time.perf_counter() if self.profile else None
            change_before = metrics['change_check_seconds']
            metrics["candidates"] += len(patterns)
            if metrics["candidates"] > candidate_limit:
                raise RuntimeError("candidate budget exceeded; no cache commit")
            records, full, inc, dec, both = {}, [], [], [], []
            for p in patterns:
                if self.profile:
                    observed_this_window.add(p)
                    if p not in self.observed_patterns:
                        metrics['first_seen_candidates'] += 1
                if p in self.cache:
                    metrics['previous_resident_candidates'] += 1
                else:
                    metrics['absent_previous_candidates'] += 1
                if p in cache:
                    records[p] = replace(cache[p], received=agg.expected)
                    cache.move_to_end(p)
                    metrics["reused_candidates"] += 1
                elif p in pending:
                    a, d = may_change(p, "added"), may_change(p, "deleted")
                    if a and d:
                        both.append(p)
                    elif a:
                        inc.append(p)
                    elif d:
                        dec.append(p)
                    else:
                        old = pending.pop(p)
                        if old.mask & ((1<<shift)-1):
                            raise ValueError("unchanged candidate has expired occurrence")
                        records[p] = replace(old, mask=old.mask >> shift, received=agg.expected)
                        metrics["reused_candidates"] += 1
                        metrics["fine_reused_candidates"] += 1
                else:
                    if p in self.cache:
                        if consecutive and p[0] not in dirty:
                            metrics['window_eviction_misses'] += 1
                        else:
                            metrics['previous_unusable_candidates'] += 1
                    if self.profile and p in self.observed_patterns:
                        metrics['seen_before_full_candidates'] += 1
                    full.append(p)
            metrics["full_candidates"] += len(full)
            metrics["delta_add_candidates"] += len(inc)
            metrics["delta_delete_candidates"] += len(dec)
            metrics["delta_both_candidates"] += len(both)
            if self.profile:
                metrics['candidate_dispatch_seconds'] += time.perf_counter()-dispatch_started-(metrics['change_check_seconds']-change_before)
            exchange_start = time.perf_counter() if self.profile else None
            queried = transport.fetch_many(dict(full=full, added=inc+both, deleted=dec+both))
            if self.profile:
                metrics['exchange_seconds'] += time.perf_counter()-exchange_start
            update_started = time.perf_counter() if self.profile else None
            records.update(queried['full'])
            additions, deletions = queried['added'], queried['deleted']
            zero = PatternEntry()
            for p in inc+dec+both:
                old = pending.pop(p)
                a, d = additions.get(p, zero), deletions.get(p, zero)
                if old.mask & ((1<<shift)-1) != d.mask:
                    raise ValueError("expired batch presence contradicts old window")
                mask = (old.mask >> shift) | (a.mask << (h["width"]-shift))
                e = PatternEntry(old.utility-d.utility+a.utility,
                               old.remaining-d.remaining+a.remaining,
                               old.twu-d.twu+a.twu, mask, agg.expected)
                if (min(e.utility, e.remaining, e.twu) < 0 or e.utility+e.remaining > e.twu
                        or (not e.mask and (e.utility or e.remaining or e.twu))):
                    raise ValueError("invalid updated contribution")
                records[p] = e
            if self.profile:
                metrics['contribution_update_seconds'] += time.perf_counter()-update_started
            store_started = time.perf_counter() if self.profile else None
            for p, e in records.items():
                store(p, e)
            if self.profile:
                metrics['cache_store_seconds'] += time.perf_counter()-store_started
            pack_started = time.perf_counter() if self.profile else None
            selected = {p:records[p] for p in patterns}
            if self.profile:
                metrics['candidate_dispatch_seconds'] += time.perf_counter()-pack_started
            return selected

        singleton = evaluate([(i,) for i in universe]) if universe else {}
        filter_started = time.perf_counter() if self.profile else None
        filter_gap = metrics['gap_seconds']
        filter_period = metrics['period_seconds']
        eligible = []
        for i in universe:
            e = singleton[(i,)]
            if e.twu < constraints.min_utility:
                metrics["pruned_twu"] += 1
            elif period_pruning and not periodic_ok(e.mask):
                metrics["pruned_period"] += 1
            else:
                eligible.append(i)

        if self.profile:
            metrics['singleton_filter_seconds'] += time.perf_counter()-filter_started-(metrics['gap_seconds']-filter_gap)-(metrics['period_seconds']-filter_period)

        def visit(p, e):
            if self.profile:
                decision_started = time.perf_counter()
                decision_gap = metrics['gap_seconds']
                decision_period = metrics['period_seconds']
                def decision_done():
                    metrics['node_decision_seconds'] += time.perf_counter()-decision_started-(metrics['gap_seconds']-decision_gap)-(metrics['period_seconds']-decision_period)
            # Low-utility leaves need neither a branch decision nor a summary.
            # For other nodes, calculate the exact gate once and reuse it below.
            periods = branch_ok = None
            if fast_gap:
                if e.utility >= constraints.min_utility:
                    branch_ok = periodic_ok(e.mask)
                    if branch_ok:
                        periods = period_stats(e.mask)
            elif period_pruning or e.utility >= constraints.min_utility:
                periods = period_stats(e.mask)
            if periods is not None and constraints.accepts(e.utility, periods):
                results[p] = dict(utility=e.utility, bitmap=e.mask, support_batches=periods.support,
                                min_period=periods.min_period, max_period=periods.max_period,
                                average_period=periods.average_period)
            if len(p) >= constraints.max_length:
                if self.profile:
                    decision_done()
                return
            if e.twu < constraints.min_utility:
                metrics['pruned_twu'] += 1
                if self.profile:
                    decision_done()
                return
            if period_pruning:
                if branch_ok is None:
                    branch_ok = periodic_ok(e.mask) if fast_gap else constraints.periodic_branch_ok(periods)
                if not branch_ok:
                    metrics['pruned_period'] += 1
                    if self.profile:
                        decision_done()
                    return
            if e.utility+e.remaining < constraints.min_utility:
                metrics['pruned_reu'] += 1
                if self.profile:
                    decision_done()
                return
            if self.profile:
                decision_done()
            generation_started = time.perf_counter() if self.profile else None
            generation_gap = metrics['gap_seconds']
            generation_period = metrics['period_seconds']
            children = []
            for j in eligible:
                if j > p[-1]:
                    if period_pruning and not periodic_ok(e.mask & singleton[(j,)].mask):
                        metrics["pruned_preperiod"] += 1
                    else:
                        children.append(p+(j,))
            if self.profile:
                metrics['candidate_generation_seconds'] += time.perf_counter()-generation_started-(metrics['gap_seconds']-generation_gap)-(metrics['period_seconds']-generation_period)
            for child, value in (evaluate(children) if children else {}).items():
                visit(child, value)

        for i in eligible:
            visit((i,), singleton[(i,)])
        finalize_started = time.perf_counter() if self.profile else None
        if self.cache_policy != 'legacy_lru':
            staged = cache
            cache = staged.finalize()
            metrics.update(cache_evictions=staged.evictions, cache_admissions=staged.admissions,
                cache_alignment_clones=staged.aligned, cache_carry_entries=staged.carried)
        self.cache, self.context, self.catalogs = cache, context, catalogs
        if self.profile:
            self.observed_patterns.update(observed_this_window)
        metrics["unvisited_delta_entries_discarded"] = len(pending)
        metrics["cache_entries"] = len(cache)
        metrics["accepted"] = len(results)
        metrics["period_cache_hits"] = period_memo.hits if period_memo is not None else 0
        metrics["period_cache_entries"] = len(period_memo.cache) if period_memo is not None else 0
        metrics['gap_checks'] = gap_gate.calls if gap_gate is not None else 0
        metrics['gap_cache_hits'] = gap_gate.hits if gap_gate is not None else 0
        metrics['gap_cache_entries'] = len(gap_gate.cache) if gap_gate is not None else 0
        if period_memo is not None:
            metrics["period_calls"] = period_memo.calls
        metrics["queried_candidates"] = sum(metrics[k] for k in ("full_candidates", "delta_add_candidates",
                                                              "delta_delete_candidates", "delta_both_candidates"))
        for pos, name in enumerate(("joins", "join_comparisons", "cache_hits", "delta_queries", "delta_joins", "delta_comparisons")):
            metrics[name] = sum(getattr(c, name, 0)-b[pos] for c, b in zip(clients, counters_before))
        if self.profile:
            metrics['finalize_seconds'] += time.perf_counter()-finalize_started
        metrics['cache_policy'] = self.cache_policy
        # Journal release is part of the timed update, only after every query/search succeeds.
        for client in clients:
            if hasattr(client, 'acknowledge'):
                client.acknowledge(h['end'])
        metrics["mining_seconds"] = time.perf_counter()-begin
        if self.profile:
            metrics['unattributed_seconds'] = metrics['mining_seconds']-sum(metrics[k] for k in phases)-metrics['exchange_seconds']-metrics['gap_seconds']-metrics['period_seconds']
        if self.profile:
            metrics["other_seconds"] = (metrics["mining_seconds"]-metrics["period_seconds"]
                                      -metrics['gap_seconds']-metrics['exchange_seconds']
                                      -metrics["full_fetch_seconds"]-metrics["delta_fetch_seconds"])
        return results, metrics
