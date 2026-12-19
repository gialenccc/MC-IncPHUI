"""Run the five mining methods on the same sequence of hourly windows."""
import time

from mc_incphui.interval_delta.client import IntervalClient
from mc_incphui.interval_delta.server import IntervalServer
from mc_incphui.server_cache_study.server import ControlServer
from mc_incphui.stats_only.client import StatisticsClient
from mc_incphui.stats_only.server import StatisticsServer


METHODS = ("M0", "M1", "M2", "M3", "M4")


def make_server(method, cache_capacity, period_cache, *, catalog_delta=True, candidate_delta=True):
    options = dict(cache_capacity=cache_capacity, period_cache=period_cache, catalog_delta=catalog_delta)
    if method in ("M0", "M1"):
        options["cache_capacity"] = 0
    if method in ("M0", "M1", "M2"):
        return StatisticsServer(**options, candidate_delta=candidate_delta)
    if not candidate_delta:
        raise ValueError("candidate-delta ablation is supported by the M0-M2 server")
    options["cache_policy"] = "snapshot_lru"
    if method == "M3":
        return ControlServer(**options)
    if method == "M4":
        return IntervalServer(**options)
    raise ValueError(f"unknown method: {method}")


def iter_windows(method, buckets, constraints, *, width, first_end, last_end,
                 stride=1, client_count=1, cache_capacity=100_000,
                 period_cache=True, candidate_limit=500_000, query_batch_size=128,
                 period_pruning=True, reset_server_per_window=False,
                 catalog_delta=True, candidate_delta=True):
    """Yield (start, end, patterns, metrics) from buckets[hour][client_id]."""
    if method not in METHODS:
        raise ValueError(f"unknown method: {method}")
    if min(width, stride, client_count, candidate_limit, query_batch_size) < 1:
        raise ValueError("width, stride, client count and query limits must be positive")
    if first_end < width or last_end < first_end:
        raise ValueError("require width <= first_end <= last_end")
    if cache_capacity < 0:
        raise ValueError("cache capacity must be nonnegative")

    client_type = IntervalClient if method == "M4" else StatisticsClient
    clients = server = previous_end = None
    for end in range(first_end, last_end + 1, stride):
        start = end - width + 1
        rebuild = previous_end is None or method == "M0"
        started = time.perf_counter()
        if rebuild:
            clients = server = None
            clients = [client_type(i, width, cache_size=64) for i in range(client_count)]
        first_batch = start if rebuild else previous_end + 1
        for batch in range(first_batch, end + 1):
            by_client = buckets.get(batch, {})
            for client in clients:
                client.append(batch, by_client.get(client.client_id, ()))
        if rebuild or reset_server_per_window:
            server = make_server(method, cache_capacity, period_cache,
                                 catalog_delta=catalog_delta, candidate_delta=candidate_delta)
        maintenance = time.perf_counter() - started

        started = time.perf_counter()
        found, metrics = server.mine(clients, constraints, candidate_limit=candidate_limit,
                                     query_batch_size=query_batch_size, period_pruning=period_pruning)
        mine_call = time.perf_counter() - started
        metrics.update(index_rebuilt=rebuild, maintenance_seconds=maintenance,
                       mine_call_seconds=mine_call, total_seconds=maintenance + mine_call)
        previous_end = end
        yield start, end, found, metrics
