"""Convert a deterministic customer/time sample of X5 purchases into hourly transaction JSONL."""
import argparse
from collections import Counter
import csv
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_CEILING, ROUND_HALF_UP
from hashlib import sha256
import json
from pathlib import Path
import re

WIDTH = 168
UPDATES = 24
CLIENTS = 4
SEED = 0
UTILITY_PERCENTAGES = ("0.5", "0.55", "0.6", "0.65", "0.75", "0.85", "1")
HEADERS = ("client_id", "transaction_id", "transaction_datetime", "regular_points_received",
           "express_points_received", "regular_points_spent", "express_points_spent", "purchase_sum",
           "store_id", "product_id", "product_quantity", "trn_sum_from_iss", "trn_sum_from_red")
TIMESTAMP = re.compile(r"\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}")


def hash_id(kind, identifier):
    return int.from_bytes(sha256(f"{kind}|{SEED}|".encode("ascii") + identifier).digest()[:8], "big")


def scaled_amount(value, counts, field):
    if not value.strip():
        return None
    amount = Decimal(value) * 100
    if not amount.is_finite():
        raise ValueError(f"non-finite amount in {field}: {value}")
    rounded = amount.to_integral_value(rounding=ROUND_HALF_UP)
    counts["rounded_" + field + "_values"] += amount != rounded
    return int(rounded)


def scan(source, start, end, divisor):
    lower, upper = (t.isoformat(sep=" ").encode("ascii") for t in (start, end))
    digest = sha256()
    counts = Counter(source_data_rows=0)
    transactions = {}
    last_customer, selected = None, False
    with source.open("rb") as stream:
        header = stream.readline()
        digest.update(header)
        if tuple(next(csv.reader([header.decode("utf-8-sig")]))) != HEADERS:
            raise ValueError("unexpected purchases.csv columns")
        for raw in stream:
            digest.update(raw)
            counts["source_data_rows"] += 1
            identifier, _, rest = raw.partition(b",")
            if identifier != last_customer:
                selected = hash_id("customer", identifier) % divisor == 0
                last_customer = identifier
            if not selected:
                continue
            _, _, rest = rest.partition(b",")
            timestamp, _, _ = rest.partition(b",")
            if not lower <= timestamp < upper:
                continue
            row = next(csv.reader([raw.decode("utf-8")]))
            if len(row) != len(HEADERS) or not TIMESTAMP.fullmatch(row[2]):
                raise ValueError(f"invalid CSV record at source line {counts['source_data_rows']+1}")
            customer, txn, time = row[:3]
            store, product, quantity, issue, redeem = row[8:]
            if not all((customer, txn, store, product)):
                raise ValueError(f"missing key at source line {counts['source_data_rows']+1}")
            purchase_sum = scaled_amount(row[7], counts, "purchase_sum")
            key = customer, txn
            prior = transactions.setdefault(key, (time, store, purchase_sum, []))
            if prior[:3] != (time, store, purchase_sum):
                raise ValueError("inconsistent time, store or purchase total within a selected ticket")
            q = Decimal(quantity) if quantity else None
            if q is not None and not q.is_finite():
                raise ValueError("non-finite product quantity")
            prior[3].append((product, q, scaled_amount(issue, counts, "issue"), scaled_amount(redeem, counts, "red")))
            counts["selected_source_lines"] += 1
    counts["selected_source_tickets"] = len(transactions)
    return transactions, counts, digest.hexdigest()


def prepare_baskets(selected, counts, start):
    baskets = []
    fit = {"issue_only_ticket": Counter(), "red_amount_ticket": Counter()}
    for time, store, purchase_sum, lines in selected.values():
        use_red = any(line[3] is not None for line in lines)
        comparison = fit["red_amount_ticket" if use_red else "issue_only_ticket"]
        comparison["tickets"] += 1
        if use_red and any(line[3] is None for line in lines):
            counts["tickets_with_partial_red_amounts"] += 1
        values = Counter()
        source_sums = Counter()
        for product, quantity, issue, redeem in lines:
            amount = redeem if use_red and redeem is not None else issue
            source_sums["issue"] += issue or 0
            source_sums["red"] += redeem or 0
            source_sums["selected"] += amount or 0
            if quantity is None or quantity <= 0:
                counts["excluded_missing_or_nonpositive_quantity"] += 1
                continue
            if amount is None or amount < 0:
                counts["excluded_missing_or_negative_line_amount"] += 1
                continue
            counts["retained_source_lines"] += 1
            counts["retained_zero_amount_lines"] += amount == 0
            counts["merged_repeat_product_lines"] += product in values
            values[product] += amount
        source_sums["issue_plus_red"] = source_sums["issue"] + source_sums["red"]
        if purchase_sum is not None:
            for strategy, total in source_sums.items():
                comparison[strategy + "_total_exact"] += total == purchase_sum
                comparison[strategy + "_within_one_amount_unit"] += abs(total-purchase_sum) <= 100
        if not values:
            counts["excluded_tickets_without_usable_lines"] += 1
            continue
        timestamp = datetime.fromisoformat(time)
        batch = int((timestamp-start).total_seconds()//3600) + 1
        client = hash_id("store", store.encode("utf-8")) % CLIENTS
        baskets.append((batch, client, timestamp, values))
    return baskets, fit


def benchmark_thresholds(initial_tu):
    return {percent: int((Decimal(percent) * initial_tu / 100).to_integral_value(rounding=ROUND_CEILING))
            for percent in UTILITY_PERCENTAGES}


def store_outputs(source, target, start, divisor):
    files = {key: target / name for key, name in (
        ("input", "purchases_benchmark.jsonl"), ("products", "item_codes.json"),
        ("manifest", "manifest.json"))}
    if any(file.exists() for file in files.values()):
        raise FileExistsError(f"output already exists: {target}")
    before = source.stat()
    end = start + timedelta(hours=WIDTH+UPDATES)
    selected, counts, digest = scan(source, start, end, divisor)
    after = source.stat()
    if (before.st_size, before.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise ValueError("source file changed during the scan")
    baskets, fit = prepare_baskets(selected, counts, start)
    if not baskets:
        raise ValueError("no usable transactions after sampling")
    codes = {item: i for i, item in enumerate(sorted({item for _, _, _, b in baskets for item in b}), 1)}
    items_per_basket, clients, active_hours = Counter(), Counter(), Counter()
    initial_tu = total_tu = 0
    target.mkdir(parents=True, exist_ok=True)
    with files["input"].open("x", encoding="utf-8", newline="\n") as stream:
        for batch, client, _, basket in sorted(baskets, key=lambda b:(b[0], b[2], b[1])):
            values = sorted([codes[product], amount] for product, amount in basket.items())
            tu = sum(basket.values())
            stream.write(json.dumps(dict(batch=batch, client=client, values=values, tu=tu),
                                    separators=(",", ":"))+"\n")
            total_tu += tu
            initial_tu += tu if batch <= WIDTH else 0
            items_per_basket[len(basket)] += 1
            active_hours[batch] += 1
            clients[client] += 1
    files["products"].write_text(json.dumps({code: name for name, code in codes.items()},
                                             indent=2)+"\n", encoding="utf-8")
    manifest = dict(
        source=dict(path=str(source.resolve()), bytes=before.st_size, sha256=digest,
                    possible_source="X5 Retail Hero, matching public purchases.csv header",
                    source_description="https://ods.ai/competitions/x5-retailhero-uplift-modeling/data"),
        sampling=dict(start_inclusive=start.isoformat(sep=" "), end_exclusive=end.isoformat(sep=" "),
                      customer_rule=f"SHA256 first 8 bytes as big-endian, customer|{SEED}|client_id, modulo {divisor} equals zero",
                      customer_sampling_nominal_percent=100/divisor, seed=SEED,
                      sampled_customers=len({customer for customer, _ in selected}),
                      sampled_stores=len({ticket[1] for ticket in selected.values()})),
        conversion=dict(ticket_key=["client_id", "transaction_id"],
                        time_axis="Original wall-clock hour, timezone unspecified. Keep absolute empty hours.",
                        utility="Product-line amount proxy rounded half-up to 0.01 reported currency units. Use trn_sum_from_red when populated, otherwise trn_sum_from_iss.",
                        transaction_utility="Sum of retained product-line utility. Keep zero-amount positive-quantity lines.",
                        participant_rule=f"Map store_id with SHA256 first 8 bytes as big-endian, store|{SEED}|store_id, modulo {CLIENTS}.",
                        simulated_clients=CLIENTS),
        receipt_sum_checks=fit, audit=dict(counts),
        transactions=len(baskets), item_codes=len(codes),
        max_items_per_transaction=max(items_per_basket),
        mean_items_per_transaction=sum(size*n for size, n in items_per_basket.items())/len(baskets),
        item_counts_per_transaction=dict(sorted(items_per_basket.items())),
        clients=[clients[i] for i in range(CLIENTS)], total_utility=total_tu,
        active_hours=len(active_hours), empty_hours=WIDTH+UPDATES-len(active_hours),
        benchmark=dict(width=WIDTH, stride=1, first_end=WIDTH, last_end=WIDTH+UPDATES, max_length=5, max_period=60,
                       candidate_limit=500000,
                       initial_window_transactions=sum(n for batch, n in active_hours.items() if batch <= WIDTH),
                       initial_window_total_utility=initial_tu,
                       minimum_utility_by_percent=benchmark_thresholds(initial_tu)),
        files={key:dict(path=file.name, sha256=sha256(file.read_bytes()).hexdigest())
               for key, file in files.items() if key != "manifest"})
    files["manifest"].write_text(json.dumps(manifest, indent=2)+"\n", encoding="utf-8")
    print(json.dumps({key:manifest[key] for key in ("source", "sampling", "audit", "transactions", "item_codes", "benchmark", "receipt_sum_checks")}), flush=True)


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source", type=Path)
    cli.add_argument("output", type=Path)
    cli.add_argument("--start", type=datetime.fromisoformat, default=datetime(2019, 1, 21))
    cli.add_argument("--customer-divisor", type=int, default=200)
    args = cli.parse_args()
    if args.customer_divisor < 1 or args.start.tzinfo or args.start.minute or args.start.second or args.start.microsecond:
        cli.error("customer divisor must be positive and start must be a timezone-free hour boundary")
    store_outputs(args.source, args.output, args.start, args.customer_divisor)
