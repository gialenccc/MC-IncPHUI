"""Run MC-IncPHUI and baseline methods on an hourly transaction stream."""

import argparse
from dataclasses import replace
import hashlib
import json
import math
from pathlib import Path
import sys
import time

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from mc_incphui.common import Constraints
from mc_incphui.engine import iter_windows
from mc_incphui.io import pattern_digest, read_buckets
from mc_incphui.lazy_server import StatisticsServer as LazyServer
from mc_incphui.ordered_server import StatisticsServer as OrderedServer
from mc_incphui.selected_pairs import PairClient
from mc_incphui.vertical_oracle import load_hourly_transactions, mine_window_exact

SCREENING_RULES = ("Off", "Separate", "Cover", "Joint", "Cross", "Subset", "Tight")
METHODS = ("Rebuild", "IndexInc", "StatInc", "MC-IncPHUI")
CACHE_POLICIES = ("compact", "snapshot", "rolling", "lazy")


def load_stream_config(stream_key):
    configs_path = REPO_ROOT / "data" / "configs.json"
    configs = json.loads(configs_path.read_text(encoding="utf-8"))
    if stream_key not in configs:
        raise ValueError(f"Unknown stream preset: {stream_key}")
    cfg = configs[stream_key]
    if cfg["file"] is None:
        raise ValueError(
            f"Stream {stream_key} is not bundled; pass --input PATH to a prepared JSONL file."
        )
    return cfg, REPO_ROOT / "data" / cfg["file"]


def repartition_buckets(buckets, target_clients):
    """Deterministically map a 4-client stream to another client count."""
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


def run_mc_or_statinc(
    method,
    buckets,
    constraints,
    *,
    width,
    first_end,
    last_end,
    client_count,
    cache_capacity,
    byte_budget,
    period_cache,
    candidate_limit,
    query_batch_size,
    rule,
    policy,
):
    mc = method == "MC-IncPHUI"
    effective_policy = policy if mc else "rolling"
    use_lazy = effective_policy == "lazy"
    server_cls = LazyServer if use_lazy else OrderedServer
    server = server_cls(
        cache_capacity=cache_capacity,
        period_cache=period_cache,
        budget=byte_budget,
        policy=effective_policy,
        with_pairs=mc and not use_lazy,
        expired_mask=mc,
        bitmap_routing=mc,
    )
    if hasattr(server, "rule"):
        server.rule = rule if mc else "Off"

    clients = [PairClient(i, width, cache_size=64) for i in range(client_count)]
    previous_end = None
    for end in range(first_end, last_end + 1):
        start = end - width + 1
        t0 = time.perf_counter()
        first_batch = start if previous_end is None else previous_end + 1
        for hour in range(first_batch, end + 1):
            by_client = buckets.get(hour, {})
            for client in clients:
                client.append(hour, by_client.get(client.client_id, ()))
        found, metrics = server.mine(
            clients,
            constraints,
            candidate_limit=candidate_limit,
            query_batch_size=query_batch_size,
        )
        elapsed = time.perf_counter() - t0
        previous_end = end
        yield start, end, found, metrics, elapsed


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--stream",
        choices=("S2", "S3", "A21", "Y"),
        default="S2",
        help="Preset stream configuration from data/configs.json (default: S2)",
    )
    parser.add_argument(
        "--input",
        type=Path,
        help="Override input JSONL path (required when --stream Y or custom data)",
    )
    parser.add_argument(
        "--method",
        choices=METHODS,
        default="MC-IncPHUI",
        help="Mining method to execute (default: MC-IncPHUI)",
    )
    parser.add_argument(
        "--rule",
        choices=SCREENING_RULES,
        default=None,
        help="Sibling screening rule for MC-IncPHUI (default: Tight; Off when --policy lazy)",
    )
    parser.add_argument(
        "--policy",
        choices=CACHE_POLICIES,
        default="compact",
        help="Candidate cache policy for MC-IncPHUI (default: compact)",
    )
    parser.add_argument(
        "--updates",
        type=int,
        default=5,
        help="Number of sliding-window updates after the initial window (default: 5)",
    )
    parser.add_argument("--clients", type=int, help="Override number of simulated clients")
    parser.add_argument("--min-utility", type=int, help="Override absolute minimum utility threshold")
    parser.add_argument("--max-period", type=int, help="Override maximum periodicity (hours)")
    parser.add_argument("--max-length", type=int, help="Override maximum itemset length")
    parser.add_argument("--budget-mib", type=int, help="Override server byte budget in MiB")
    parser.add_argument(
        "--verify",
        action="store_true",
        help="Verify each window against the independent centralized vertical oracle",
    )
    parser.add_argument(
        "--output",
        type=Path,
        help="Optional path to save per-window metrics as JSONL",
    )
    return parser.parse_args()


def main():
    args = parse_args()
    configs = json.loads((REPO_ROOT / "data" / "configs.json").read_text(encoding="utf-8"))
    cfg = configs[args.stream]
    if args.input is not None:
        input_path = args.input.resolve()
    elif cfg["file"] is not None:
        input_path = REPO_ROOT / "data" / cfg["file"]
    else:
        raise SystemExit(
            f"Stream {args.stream} is not bundled. Provide --input PATH to the prepared JSONL."
        )

    width = cfg["width"]
    first_end = cfg["first_end"]
    last_end = min(cfg["last_end"], first_end + args.updates)
    client_count = args.clients or cfg["clients"]
    byte_budget = (args.budget_mib * (1 << 20)) if args.budget_mib else cfg["byte_budget"]

    if args.method == "MC-IncPHUI" and args.policy == "lazy":
        if args.rule not in (None, "Off"):
            raise SystemExit(
                "--policy lazy runs the cache-policy ablation without pair summaries or "
                "sibling screening; use --rule Off (or omit --rule)."
            )
        effective_rule = "Off"
    else:
        effective_rule = args.rule or "Tight"

    c_raw = dict(cfg["constraints"])
    if args.min_utility is not None:
        c_raw["min_utility"] = args.min_utility
    if args.max_period is not None:
        c_raw["max_period"] = args.max_period
    if args.max_length is not None:
        c_raw["max_length"] = args.max_length
    if c_raw.get("max_average") is None:
        c_raw["max_average"] = math.inf
    constraints = Constraints(**c_raw)

    read_clients = max(cfg["clients"], client_count)
    buckets = read_buckets(input_path, read_clients)
    if client_count != cfg["clients"]:
        buckets = repartition_buckets(buckets, client_count)
    exact_hours = load_hourly_transactions(input_path, constraints.max_length) if args.verify else None

    out_fp = args.output.open("w", encoding="utf-8") if args.output else None
    try:
        if args.method in ("Rebuild", "IndexInc"):
            internal = "M0" if args.method == "Rebuild" else "M1"
            window_iter = (
                (s, e, f, m, m["total_seconds"])
                for s, e, f, m in iter_windows(
                    internal,
                    buckets,
                    constraints,
                    width=width,
                    first_end=first_end,
                    last_end=last_end,
                    client_count=client_count,
                    cache_capacity=0,
                    period_cache=cfg["period_cache"],
                    candidate_limit=cfg["candidate_limit"],
                    query_batch_size=cfg["query_batch_size"],
                )
            )
        else:
            window_iter = run_mc_or_statinc(
                args.method,
                buckets,
                constraints,
                width=width,
                first_end=first_end,
                last_end=last_end,
                client_count=client_count,
                cache_capacity=cfg["cache_capacity"],
                byte_budget=byte_budget,
                period_cache=cfg["period_cache"],
                candidate_limit=cfg["candidate_limit"],
                query_batch_size=cfg["query_batch_size"],
                rule=effective_rule,
                policy=args.policy,
            )

        for start, end, found, metrics, elapsed in window_iter:
            digest = pattern_digest(found)
            verified = None
            if exact_hours is not None:
                ref_found, ref_digest = mine_window_exact(exact_hours, end, width, constraints)
                if len(found) != len(ref_found) or digest != ref_digest:
                    raise RuntimeError(
                        f"Verification failed at window [{start}, {end}]: "
                        f"got {len(found)} patterns ({digest[:12]}), "
                        f"expected {len(ref_found)} ({ref_digest[:12]})"
                    )
                verified = True

            record = {
                "stream": args.stream,
                "method": args.method,
                "rule": effective_rule if args.method == "MC-IncPHUI" else None,
                "policy": args.policy if args.method == "MC-IncPHUI" else None,
                "start": start,
                "end": end,
                "patterns": len(found),
                "sha256": digest,
                "candidates": metrics["candidates"],
                "client_queries": metrics["client_queries"],
                "bytes_up": metrics["bytes_up"],
                "bytes_down": metrics["bytes_down"],
                "seconds": round(elapsed, 6),
            }
            if verified is not None:
                record["verified"] = verified

            line = json.dumps(record)
            print(line, flush=True)
            if out_fp is not None:
                out_fp.write(line + "\n")
    finally:
        if out_fp is not None:
            out_fp.close()


if __name__ == "__main__":
    main()
