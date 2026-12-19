"""MC-IncPHUI coordinator with budgeted pair summaries and cache policies."""
from dataclasses import replace
import json
import time
from mc_incphui.common import summarize
from mc_incphui.server import PatternEntry, Aggregator, wire
from mc_incphui.branch_reuse.server import BranchServer
from mc_incphui.bidirectional_delta.periods import PeriodMemo
from mc_incphui.bounded_gap.periods import MaxGapGate
from mc_incphui.exchange.catalog import decode_catalog, CATALOG_PROTOCOL, BUNDLE_PROTOCOL
from mc_incphui.stats_only.transport import StatisticsTransport as ExchangeTransport
from mc_incphui.bitmap_transport import BitmapTransport
from mc_incphui.candidate_store import CandidateStore
from mc_incphui.budgeted_pairs import charge, choose
from mc_incphui.selected_pairs import PairSnapshot


class StatisticsServer(BranchServer):
    def __init__(self, cache_capacity=20000, routing=True, fine_grained=True,
                 profile=False, period_cache=True, period_cache_capacity=16384,
                 fast_gap=True, full_routing=True, bundle=True, catalog_delta=True,
                 *, candidate_delta=True, expired_mask=True, bitmap_routing=True,
                 budget=16 * 1024 * 1024, policy="rolling", with_pairs=False, rule="Off"):
        super().__init__(cache_capacity, reuse=True)
        if period_cache_capacity < 0:
            raise ValueError("invalid period cache capacity")
        self.rule = rule
        self.routing = routing
        self.fine_grained = fine_grained
        self.profile = profile
        self.period_cache = period_cache
        self.period_cache_capacity = period_cache_capacity
        self.fast_gap = fast_gap
        self.candidate_delta = candidate_delta
        self.full_routing, self.bundle, self.catalog_delta = full_routing, bundle, catalog_delta
        self.catalogs = {}
        self.expired_mask = expired_mask
        self.bitmap_routing = bitmap_routing
        if policy not in ("rolling", "snapshot", "compact"):
            raise ValueError("unknown candidate cache policy")
        self.total_budget = budget
        self.pair_budget = min(budget // 4, 256 * 1024) if with_pairs else 0
        self.budget = budget - self.pair_budget
        self.policy = policy
        self.cache = CandidateStore(cache_capacity, self.budget, compact=policy == "compact")
        self.pair_snapshot = None
        self.pair_charge = 0

    def mine(self, clients, constraints, candidate_limit=200000, query_batch_size=128,
             *, period_pruning=True):
        if not clients or len({c.client_id for c in clients}) != len(clients):
            raise ValueError("unique nonempty participants required")
        if candidate_limit < 1 or query_batch_size < 1:
            raise ValueError("positive query budgets required")
        begin = time.perf_counter()
        metrics = dict(expired_candidates_skipped=0, pair_bytes=0, pair_queries=0,
                       tracked_pairs=0, pruned_pair=0, pair_budget_resets=0,
                       candidates=0, full_candidates=0, delta_add_candidates=0,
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
        h = hellos[0]
        keys = ("version", "start", "end", "width", "order")
        if any(any(x[k] != h[k] for k in keys) for x in hellos):
            raise ValueError("participants must share one immutable window")
        if h["end"]-h["start"]+1 != h["width"] or h["version"] != h["end"]:
            raise ValueError("invalid window boundaries/version")
        roster = tuple(sorted((x["client"], x.get("instance")) for x in hellos))
        context = dict(start=h["start"], end=h["end"], width=h["width"], order=h["order"], roster=roster)
        previous = self.context
        consecutive = bool(previous and all(x.get("instance") for x in hellos)
                           and previous["roster"] == roster and previous["width"] == h["width"]
                           and previous["order"] == h["order"] and previous["end"]+1 == h["end"]
                           and previous["start"]+1 == h["start"])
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
        delta_capable = consecutive and all(x.get("batch_delta") == "single_completed_transition_v1" for x in hellos)
        dirty = added | deleted
        universe = sorted({i for x in hellos for i in x["items"]})
        roots = set(universe) | dirty
        for a, d in ((False, False), (True, False), (False, True), (True, True)):
            metrics["roots_%d%d" % (a, d)] = sum((i in added) == a and (i in deleted) == d for i in roots)
        metrics["transition_reusable"] = int(consecutive)
        metrics["delta_capable"] = int(delta_capable)
        previous_cache = self.cache
        cache = CandidateStore(self.capacity, self.budget, compact=self.policy == "compact")
        pending = {}
        frozen = self.policy != "rolling"
        if consecutive and not frozen:
            for p, e in self.cache.items():
                if p[0] not in dirty:
                    if e.mask & 1:
                        raise ValueError("clean-root flag contradicts expired occurrence")
                    cache.put(p, replace(e, mask=e.mask >> 1))
                elif delta_capable:
                    pending[p] = e  # Read-only previous snapshot; update lazily when visited.
        metrics["invalidated_candidates"] = (len(previous_cache) - len(cache) - len(pending)
                                             if not frozen or not consecutive else 0)
        agg = Aggregator([c.client_id for c in clients], h["width"])
        delta_agg = Aggregator([c.client_id for c in clients], 1)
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
            cache.put(p, entry)

        transport_type = BitmapTransport if self.bitmap_routing else ExchangeTransport
        transport = transport_type(clients, hellos, h, previous, catalogs, local_flags, metrics, agg, delta_agg,
            query_batch_size=query_batch_size, routing=self.routing, full_routing=self.full_routing, bundle=self.bundle,
            leaf_length=constraints.max_length)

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

        def may_change(p, scope):
            # A union across clients can contain every item while no one client
            # contains them all. Check each client separately. Positive flags
            # remain an upper bound: exact same-transaction joins are mandatory.
            if self.fine_grained:
                if self.bitmap_routing:
                    return bool(transport.recipients(p, scope))
                return any(all(i in flags[scope] for i in p) for flags in local_flags.values())
            return p[0] in (added if scope == "added" else deleted)

        def evaluate(patterns):
            metrics["candidates"] += len(patterns)
            if metrics["candidates"] > candidate_limit:
                raise RuntimeError("candidate budget exceeded; no cache commit")
            records, full, inc, dec, both, changed = {}, [], [], [], [], {}
            for p in patterns:
                current = cache.get(p, touch=True)
                if current is not None:
                    records[p] = replace(current, received=agg.expected)
                    metrics["reused_candidates"] += 1
                    continue
                old = None
                if frozen and consecutive:
                    old = previous_cache.get(p)
                    if old is not None and p[0] not in dirty:
                        if old.mask & 1:
                            raise ValueError("clean-root flag contradicts expired occurrence")
                        records[p] = replace(old, mask=old.mask >> 1, received=agg.expected)
                        metrics["reused_candidates"] += 1
                        continue
                    if not delta_capable:
                        old = None
                elif not frozen:
                    old = pending.get(p)
                if old is not None:
                    a, d = may_change(p, "added"), may_change(p, "deleted")
                    if a and d:
                        both.append(p)
                    elif a:
                        inc.append(p)
                    elif d:
                        dec.append(p)
                    else:
                        pending.pop(p, None)
                        if old.mask & 1:
                            raise ValueError("unchanged candidate has expired occurrence")
                        records[p] = replace(old, mask=old.mask >> 1, received=agg.expected)
                        metrics["reused_candidates"] += 1
                        metrics["fine_reused_candidates"] += 1
                        continue
                    changed[p] = old
                else:
                    full.append(p)
            changing = inc + dec + both
            if self.candidate_delta:
                metrics["delta_add_candidates"] += len(inc)
                metrics["delta_delete_candidates"] += len(dec)
                metrics["delta_both_candidates"] += len(both)
                deleted = dec + both
                if self.expired_mask and deleted:
                    # The aligned exact mask's lowest bit describes the sole
                    # expired hour. Keep classification and cache writes in
                    # their original order, and omit only the proven zero request.
                    needed = [p for p in deleted if changed[p].mask & 1]
                    metrics["expired_candidates_skipped"] += len(deleted) - len(needed)
                    deleted = needed
                groups = dict(full=full, added=inc + both, deleted=deleted)
            else:
                # Preserve reuse decisions and cache write order. Only replace
                # the statistics query for candidates affected by the slide.
                full.extend(changing)
                groups = dict(full=full, added=[], deleted=[])
                changing = ()
            metrics["full_candidates"] += len(full)
            exchange_start = time.perf_counter() if self.profile else None
            queried = transport.fetch_many(groups)
            if self.profile:
                metrics['exchange_seconds'] += time.perf_counter()-exchange_start
            records.update(queried['full'])
            additions, deletions = queried['added'], queried['deleted']
            zero = PatternEntry()
            for p in changing:
                old = changed[p]
                pending.pop(p, None)
                a, d = additions.get(p, zero), deletions.get(p, zero)
                if bool(old.mask & 1) != bool(d.mask):
                    raise ValueError("expired batch presence contradicts old window")
                mask = (old.mask >> 1) | (a.mask << (h["width"]-1))
                e = PatternEntry(old.utility-d.utility+a.utility,
                               old.remaining-d.remaining+a.remaining,
                               old.twu-d.twu+a.twu, mask, agg.expected)
                if (min(e.utility, e.remaining, e.twu) < 0 or e.utility+e.remaining > e.twu
                        or (not e.mask and (e.utility or e.remaining or e.twu))):
                    raise ValueError("invalid updated contribution")
                records[p] = e
            for p, e in records.items():
                store(p, e)
            return {p: records[p] for p in patterns}

        singleton = evaluate([(i,) for i in universe]) if universe else {}
        eligible = []
        for i in universe:
            e = singleton[(i,)]
            if e.twu < constraints.min_utility:
                metrics["pruned_twu"] += 1
            elif period_pruning and not periodic_ok(e.mask):
                metrics["pruned_period"] += 1
            else:
                eligible.append(i)

        pair_snapshot = None
        pair_charge = 0
        excluded = {}
        if self.pair_budget and constraints.max_length >= 2:
            previous_pairs = self.pair_snapshot if delta_capable else None
            width = h["width"]
            if previous_pairs is None:
                total_utility = sum(hello["total_utility"] for hello in hellos)
                pair_snapshot = choose(eligible, singleton, width, 32, self.pair_budget, total_utility)
            else:
                pair_snapshot = PairSnapshot(previous_pairs.items, width)
            if pair_snapshot is not None:
                pair_snapshot.refresh(clients, h["start"], h["end"], previous_pairs, metrics)
                pair_charge = charge(pair_snapshot)
                if pair_charge > self.pair_budget:
                    # A larger-than-expected live state is discarded rather
                    # than treating any missing pair as a negative result.
                    pair_snapshot = None
                    pair_charge = 0
                    metrics["pair_budget_resets"] += 1
                else:
                    excluded = pair_snapshot.excluded_extensions(
                        constraints.min_utility, periodic_ok if period_pruning else None)
                    metrics["tracked_pairs"] = len(pair_snapshot.keys)

        rule = self.rule
        def visit(p, e, siblings=None):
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
                return
            if e.twu < constraints.min_utility:
                metrics["pruned_twu"] += 1
                return
            if period_pruning:
                if branch_ok is None:
                    branch_ok = periodic_ok(e.mask) if fast_gap else constraints.periodic_branch_ok(periods)
                if not branch_ok:
                    metrics["pruned_period"] += 1
                    return
            if e.utility+e.remaining < constraints.min_utility:
                metrics["pruned_reu"] += 1
                return
            children = []
            for j in eligible:
                if j > p[-1]:
                    forbidden = excluded.get(j)
                    if forbidden and any(item in forbidden for item in p):
                        metrics["pruned_pair"] += 1
                    elif period_pruning and not periodic_ok(e.mask & singleton[(j,)].mask):
                        metrics["pruned_preperiod"] += 1
                    else:
                        children.append(p+(j,))
            if children and rule != "Off":
                children = screen(rule, children, p, e, siblings, singleton, constraints, periodic_ok, metrics)
            if children:
                batch = evaluate(children)
                for child, value in batch.items():
                    visit(child, value, batch)

        for i in eligible:
            visit((i,), singleton[(i,)])
        self.cache, self.context, self.catalogs = cache, context, catalogs
        metrics["cache_budget_bytes"] = self.budget
        metrics["cache_charged_bytes"] = cache.charged_bytes
        metrics["pair_reserved_bytes"] = self.pair_budget
        metrics["pair_charged_bytes"] = pair_charge
        metrics["server_state_bytes"] = cache.charged_bytes + pair_charge
        metrics["server_budget_bytes"] = self.total_budget
        metrics["cache_coexisting_charge"] = (previous_cache.charged_bytes + cache.peak_bytes
                                             + self.pair_charge + pair_charge)
        self.pair_snapshot, self.pair_charge = pair_snapshot, pair_charge
        metrics["cache_evictions"] = cache.evictions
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
        metrics["mining_seconds"] = time.perf_counter()-begin
        if self.profile:
            metrics["other_seconds"] = (metrics["mining_seconds"]-metrics["period_seconds"]
                                      -metrics['gap_seconds']-metrics['exchange_seconds']
                                      -metrics["full_fetch_seconds"]-metrics["delta_fetch_seconds"])
        return results, metrics

def screen(rule, children, p, e, siblings, singleton, con, ok, m):
    # Sibling-assisted candidate screening (keep later weights even if an ordered branch is pruned).
    r = con.max_length - len(p) - 1
    q = p[:-1]
    x = singleton[(p[-1],)].utility
    a, b, keep = [], [], []
    for child in reversed(children):
        j = child[-1]
        single = singleton[(j,)]
        J = single.utility
        sj = siblings.get(q + (j,)) if q else None
        if sj is not None and (sj.twu < con.min_utility or not ok(e.mask & sj.mask)):
            continue
        w = min(J, sj.utility) if sj else J
        cap = (sj or single).remaining
        base = e.utility + J
        alt = sj.utility + x if sj else float("inf")
        M = min(base, alt, e.utility + sj.utility) if sj else base
        A, B = sum(a), sum(b)
        if rule == "Separate":
            bound = base + B
        elif rule == "Cover":
            bound = min(base + B, alt + min(B, cap))
        elif rule == "Joint":
            bound = min(e.utility + w + A, alt + min(A, cap))
        elif rule == "Cross":
            bound = min(base, alt) + min(B, cap)
        elif rule == "Subset":
            bound = M + min(B, cap)
        elif rule == "Tight":
            bound = M + min(A, cap)
        else:
            raise ValueError(rule)
        if bound >= con.min_utility:
            keep.append(child)
        if r:
            if rule in ("Tight", "Joint"):
                a = sorted(a + [w], reverse=True)[:r]
            else:
                b = sorted(b + [J], reverse=True)[:r]
    keep.reverse()
    return keep
