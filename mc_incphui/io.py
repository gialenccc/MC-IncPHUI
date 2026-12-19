"""JSONL transaction stream reader and deterministic output hashing."""

import hashlib
import json
import math
from pathlib import Path

from mc_incphui.common import Transaction


def read_buckets(path, client_count):
    """Read an hourly transaction JSONL file into buckets[hour][client_id]."""
    path = Path(path)
    buckets = {}
    with path.open(encoding="utf-8-sig") as stream:
        for line_number, line in enumerate(stream, 1):
            if not line.strip():
                continue
            try:
                row = json.loads(line)
                batch = row["batch"]
                client = row["client"]
                values = row["values"]
                if type(batch) is not int or batch < 1:
                    raise ValueError("batch must be a positive integer")
                if type(client) is not int or not 0 <= client < client_count:
                    raise ValueError("client must be in [0, clients-1]")
                if not isinstance(values, list) or not values:
                    raise ValueError("values must be a nonempty list of [item, utility] pairs")
                for pair in values:
                    if (
                        not isinstance(pair, list)
                        or len(pair) != 2
                        or type(pair[0]) is not int
                        or type(pair[1]) is not int
                        or pair[1] < 0
                    ):
                        raise ValueError("items and utilities must be nonnegative integers")
                items, utilities = map(tuple, zip(*sorted(values)))
                if len(set(items)) != len(items):
                    raise ValueError("duplicate item in transaction")
                total = sum(utilities)
                tu = row.get("tu", total)
                if type(tu) is not int or not total <= tu <= 2**63 - 1:
                    raise ValueError("tu must cover the sum of utilities and fit in int64")
            except (KeyError, TypeError, ValueError) as error:
                raise ValueError(f"{path}: line {line_number}: {error}") from error
            txn = Transaction(line_number, batch, client, items, utilities, tu)
            buckets.setdefault(batch, {}).setdefault(client, []).append(txn)
    return buckets


def json_ready(value):
    if isinstance(value, float) and not math.isfinite(value):
        return None
    if isinstance(value, dict):
        return {k: json_ready(v) for k, v in value.items()}
    if isinstance(value, list):
        return [json_ready(v) for v in value]
    return value


def pattern_digest(found):
    """Compute a deterministic SHA-256 digest of mined patterns and periodicity stats."""
    patterns = [dict(stats, items=list(items)) for items, stats in sorted(found.items())]
    payload = json.dumps(json_ready(patterns), sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(payload).hexdigest()
