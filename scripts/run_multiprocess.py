"""Multi-process coordinator and K client processes communicating over OS pipes."""

import argparse
from collections import defaultdict
from dataclasses import replace
import hashlib
import json
import math
import multiprocessing as mp
import os
from pathlib import Path
import sys
import time

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from mc_incphui import combined_server, selected_pairs
from mc_incphui.bitmap_transport import BitmapTransport
from mc_incphui.common import Constraints
from mc_incphui.exchange.catalog import BUNDLE_PROTOCOL
from mc_incphui.io import pattern_digest, read_buckets
from mc_incphui.server import PatternEntry, wire


def client_worker(conn, client_id, width, use_pair_client):
    if use_pair_client:
        from mc_incphui.selected_pairs import PairClient as ClientCls
    else:
        from mc_incphui.stats_only.client import StatisticsClient as ClientCls

    client = ClientCls(client_id, width, cache_size=64)
    while True:
        msg = conn.recv()
        op = msg[0]
        if op == "stop":
            break
        if op == "append_many":
            for batch_id, txns in msg[1]:
                client.append(batch_id, txns)
            conn.send("ok")
        elif op == "hello":
            conn.send_bytes(wire(client.hello()))
        elif op == "catalog_hello":
            req = json.loads(msg[1])
            conn.send_bytes(wire(client.catalog_hello(req)))
        elif op == "reply":
            req = json.loads(msg[1])
            conn.send_bytes(wire(client.reply(req)))
        elif op == "reply_batch":
            out = [wire(client.reply(json.loads(raw))) for raw in msg[1]]
            conn.send(out)
        else:
            raise ValueError(f"Unknown client op: {op}")


class PipeClientProxy:
    def __init__(self, client_id, conn):
        self.client_id = client_id
        self.conn = conn
        self.joins = 0
        self.join_comparisons = 0
        self.cache_hits = 0

    def hello(self):
        self.conn.send(("hello",))
        return json.loads(self.conn.recv_bytes())

    def catalog_hello(self, req):
        self.conn.send(("catalog_hello", wire(req)))
        return json.loads(self.conn.recv_bytes())

    def reply(self, req):
        self.conn.send(("reply", wire(req)))
        return json.loads(self.conn.recv_bytes())


class ConcurrentPipeTransport(BitmapTransport):
    """Dispatches bundled JSON queries concurrently to all client processes over pipes."""

    def fetch_many(self, groups):
        records = {scope: {} for scope in groups}
        if not any(groups.values()):
            return records

        destinations = {scope: [[] for _ in self.clients] for scope in groups}
        for scope, patterns in groups.items():
            expected = self.aggs[scope].expected
            route = self.full_routing if scope == "full" else self.routing
            zero_count = 0
            for pattern in patterns:
                selected = self.recipients(pattern, scope) if route else expected
                records[scope][pattern] = PatternEntry(received=expected ^ selected)
                zero_count += len(self.clients)
                while selected:
                    bit = selected & -selected
                    destinations[scope][bit.bit_length() - 1].append(pattern)
                    selected ^= bit
                    zero_count -= 1
            key = "routed_full_zeros" if scope == "full" else "routed_zero_contributions"
            self.m[key] += zero_count

        pending = []
        for offset, client in enumerate(self.clients):
            local = {scope: recipients[offset] for scope, recipients in destinations.items()}
            if not any(local.values()):
                continue
            units = [("full", pattern) for pattern in local["full"]]
            added, deleted = set(local["added"]), set(local["deleted"])
            for pattern in dict.fromkeys(local["added"] + local["deleted"]):
                if pattern in added:
                    units.append(("added", pattern))
                if pattern in deleted:
                    units.append(("deleted", pattern))
            specs = []
            raw_packets = []
            for start in range(0, len(units), self.size):
                chunk = units[start : start + self.size]
                self.task += 1
                table, indices, grp_map = [], {}, {}
                for sc, p in chunk:
                    if p not in indices:
                        indices[p] = len(table)
                        table.append(p)
                    if sc not in grp_map:
                        grp_map[sc] = dict(scope=sc, indices=[])
                        if sc != "full":
                            grp_map[sc].update(self.delta_header(sc))
                    grp_map[sc]["indices"].append(indices[p])
                request = self.header()
                request.update(
                    request=self.task,
                    protocol=BUNDLE_PROTOCOL,
                    patterns=[list(p) for p in table],
                    groups=list(grp_map.values()),
                )
                down = wire(request)
                full_q = sum(sc == "full" for sc, _ in chunk)
                self.m["bundle_requests"] += 1
                self.m["bundle_groups"] += len(grp_map)
                self.m["bundle_max_queries"] = max(self.m["bundle_max_queries"], len(chunk))
                self.m["encoded_patterns"] += len(table)
                self.m["bytes_down"] += len(down)
                self.m["messages_down"] += 1
                self.m["client_queries"] += len(chunk)
                self.m["full_client_queries"] += full_q
                self.m["delta_client_queries"] += len(chunk) - full_q
                specs.append((request, table, grp_map))
                raw_packets.append(down)
            client.conn.send(("reply_batch", raw_packets))
            pending.append((client, specs))

        for client, specs in pending:
            encoded_replies = client.conn.recv()
            for encoded, (request, table, grp_map) in zip(encoded_replies, specs):
                self.m["bytes_up"] += len(encoded)
                self.m["messages_up"] += 1
                response = json.loads(encoded)
                if (
                    response.get("client") != client.client_id
                    or response.get("request") != request["request"]
                    or any(response.get(k) != request[k] for k in ("version", "start", "end", "order"))
                    or response.get("protocol") != BUNDLE_PROTOCOL
                ):
                    raise ValueError("Mismatched bundle reply")
                seen_scopes = set()
                for group in response["groups"]:
                    scope = group.get("scope")
                    if scope not in grp_map or scope in seen_scopes:
                        raise ValueError("Unexpected or duplicate bundle scope")
                    seen_scopes.add(scope)
                    wanted = set(grp_map[scope]["indices"])
                    seen = set()
                    for stat in group["statistics"]:
                        index = stat.get("index")
                        if type(index) is not int or index not in wanted or index in seen:
                            raise ValueError("Unexpected or duplicate candidate index")
                        seen.add(index)
                        self.aggs[scope].add(records[scope][table[index]], client.client_id, stat)
                    if seen != wanted:
                        raise ValueError("Missing candidate statistics in bundle reply")
                if seen_scopes != set(grp_map):
                    raise ValueError("Missing scope in bundle reply")

        for scope, entries in records.items():
            for entry in entries.values():
                self.aggs[scope].complete(entry)
        return records


def concurrent_pair_refresh(self, clients, start, end, previous, metrics):
    scope = "delta" if previous is not None else "full"
    request = wire(
        dict(
            protocol="selected_pair_summary_v1",
            start=start,
            end=end,
            scope=scope,
            items=list(self.items),
        )
    )
    for client in clients:
        client.conn.send(("reply", request))
    totals, masks, expired_totals = defaultdict(int), defaultdict(int), defaultdict(int)
    for client in clients:
        payload = client.conn.recv_bytes()
        response = json.loads(payload)
        if (response["client"], response["end"], response["scope"]) != (client.client_id, end, scope):
            raise ValueError("Unexpected pair-summary reply")
        metrics["bytes_down"] += len(request)
        metrics["bytes_up"] += len(payload)
        metrics["messages_down"] += 1
        metrics["messages_up"] += 1
        metrics["pair_bytes"] += len(request) + len(payload)
        metrics["pair_queries"] += 1
        for key, total, encoded in response["statistics"]:
            totals[key] += total
            masks[key] |= int(encoded, 16)
        for key, total in response["expired"]:
            expired_totals[key] += total

    if previous is None:
        self.entries = {key: (amount, masks[key]) for key, amount in totals.items()}
    else:
        entries = {}
        for key in previous.entries.keys() | totals.keys() | expired_totals.keys():
            old_total, old_mask = previous.entries.get(key, (0, 0))
            if bool(old_mask & 1) != (key in expired_totals):
                raise ValueError("selected-pair expiry contradicts the previous exact mask")
            total = old_total - expired_totals.get(key, 0) + totals.get(key, 0)
            mask = (old_mask >> 1) | (masks.get(key, 0) << (self.width - 1))
            if total < 0 or (total and not mask):
                raise ValueError("selected-pair contribution underflow")
            if mask:
                entries[key] = (total, mask)
        self.entries = entries


def repartition_buckets(buckets, target_clients):
    """Map a 4-client stream deterministically to 2, 4, or 8 clients."""
    if target_clients == 4:
        return buckets
    repartitioned = {}
    for hour, by_client in buckets.items():
        for cid, txns in by_client.items():
            for txn in txns:
                if target_clients == 2:
                    new_cid = cid % 2
                elif target_clients == 8:
                    bit = hashlib.sha256(str(txn.tid).encode("ascii")).digest()[0] & 1
                    new_cid = cid + 4 * bit
                else:
                    new_cid = hashlib.sha256(str(txn.tid).encode("ascii")).digest()[0] % target_clients
                repartitioned.setdefault(hour, {}).setdefault(new_cid, []).append(
                    replace(txn, client=new_cid)
                )
    return repartitioned


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--stream", choices=("S2", "S3", "A21", "Y"), default="S2")
    parser.add_argument("--input", type=Path, help="Override JSONL stream path")
    parser.add_argument("--method", choices=("IndexInc", "StatInc", "MC-IncPHUI"), default="MC-IncPHUI")
    parser.add_argument("--clients", type=int, default=4, help="Number of OS client processes (default: 4)")
    parser.add_argument("--updates", type=int, default=5, help="Number of updates after initialization")
    parser.add_argument("--budget-mib", type=int, help="Override server byte budget in MiB")
    args = parser.parse_args()

    configs = json.loads((REPO_ROOT / "data" / "configs.json").read_text(encoding="utf-8"))
    cfg = configs[args.stream]
    if args.input is not None:
        input_path = args.input.resolve()
    elif cfg["file"] is not None:
        input_path = REPO_ROOT / "data" / cfg["file"]
    else:
        raise SystemExit(f"Stream {args.stream} is not bundled; provide --input PATH.")

    width = cfg["width"]
    first_end = cfg["first_end"]
    last_end = min(cfg["last_end"], first_end + args.updates)

    c_raw = dict(cfg["constraints"])
    if c_raw.get("max_average") is None:
        c_raw["max_average"] = math.inf
    constraints = Constraints(**c_raw)

    raw_buckets = read_buckets(input_path, cfg["clients"])
    buckets = repartition_buckets(raw_buckets, args.clients)

    combined_server.BitmapTransport = ConcurrentPipeTransport
    selected_pairs.PairSnapshot.refresh = concurrent_pair_refresh

    mc = args.method == "MC-IncPHUI"
    cache_cap = 0 if args.method == "IndexInc" else cfg["cache_capacity"]
    if args.budget_mib is not None:
        budget = args.budget_mib * (1 << 20)
    else:
        budget = cfg["byte_budget"] if mc else (1 << 50)
    server = combined_server.StatisticsServer(
        cache_capacity=cache_cap,
        period_cache=cfg["period_cache"],
        budget=budget,
        policy="compact" if mc else "rolling",
        with_pairs=mc,
        expired_mask=mc,
        bitmap_routing=True,
        candidate_delta=args.method != "IndexInc",
    )

    ctx = mp.get_context("spawn" if os.name == "nt" else "fork")
    procs = []
    proxies = []
    for cid in range(args.clients):
        parent_conn, child_conn = ctx.Pipe(duplex=True)
        proc = ctx.Process(target=client_worker, args=(child_conn, cid, width, mc))
        proc.start()
        child_conn.close()
        procs.append(proc)
        proxies.append(PipeClientProxy(cid, parent_conn))

    try:
        previous_end = None
        for end in range(first_end, last_end + 1):
            start = end - width + 1
            first_batch = start if previous_end is None else previous_end + 1
            t0 = time.perf_counter()
            for proxy in proxies:
                batches = [
                    (hour, buckets.get(hour, {}).get(proxy.client_id, ()))
                    for hour in range(first_batch, end + 1)
                ]
                proxy.conn.send(("append_many", batches))
            for proxy in proxies:
                if proxy.conn.recv() != "ok":
                    raise RuntimeError("Client failed to ingest batches")

            found, metrics = server.mine(
                proxies,
                constraints,
                candidate_limit=cfg["candidate_limit"],
                query_batch_size=cfg["query_batch_size"],
            )
            elapsed = time.perf_counter() - t0
            previous_end = end
            print(
                json.dumps(
                    {
                        "stream": args.stream,
                        "method": args.method,
                        "rule": "Off" if mc else None,
                        "clients": args.clients,
                        "start": start,
                        "end": end,
                        "patterns": len(found),
                        "sha256": pattern_digest(found),
                        "bytes_up": metrics["bytes_up"],
                        "bytes_down": metrics["bytes_down"],
                        "seconds": round(elapsed, 6),
                    }
                ),
                flush=True,
            )
    finally:
        for proxy in proxies:
            try:
                proxy.conn.send(("stop",))
                proxy.conn.close()
            except OSError:
                pass
        for proc in procs:
            proc.join(timeout=10)


if __name__ == "__main__":
    main()
