"""Convert French bakery ticket lines into hourly transaction JSONL."""
import argparse
from collections import Counter
import csv
from datetime import datetime, timedelta
from decimal import Decimal, ROUND_CEILING
from hashlib import sha256
import json
from pathlib import Path

CLIENTS = 4
SEED = 0
WIDTH = 168
UPDATES = 24
RATIOS = ("0.001", "0.0025", "0.005", "0.0075", "0.01", "0.015", "0.02")


def checksum(path):
    digest = sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(2**20), b""):
            digest.update(block)
    return digest.hexdigest()


def read_sales(path):
    baskets = {}
    timestamps = {}
    items = set()
    counts = Counter()
    with path.open(encoding="utf-8-sig", newline="") as stream:
        reader = csv.DictReader(stream)
        for row in reader:
            try:
                timestamp = datetime.fromisoformat(row["date"] + "T" + row["time"])
                ticket = Decimal(row["ticket_number"])
                quantity = Decimal(row["Quantity"])
                cents = Decimal(row["unit_price"].replace("€", "").strip().replace(",", ".")) * 100
                article = row["article"].strip()
                if (not article or any(value != value.to_integral_value()
                                       for value in (ticket, quantity, cents))):
                    raise ValueError("expected an article name and integral ticket, quantity and cents")
                ticket = int(ticket)
                quantity, cents = int(quantity), int(cents)
            except (ValueError, ArithmeticError, KeyError, AttributeError) as error:
                raise ValueError(f"{path}, row {reader.line_num}: {error}") from error
            if timestamps.setdefault(ticket, timestamp) != timestamp:
                raise ValueError(f"ticket {ticket} has conflicting timestamps")
            counts["source_lines"] += 1
            if quantity <= 0:
                counts["excluded_nonpositive_quantity_lines"] += 1
                continue
            if cents <= 0:
                counts["excluded_nonpositive_price_lines_with_positive_quantity"] += 1
                continue
            items.add(article)
            basket = baskets.setdefault(ticket, Counter())
            counts["merged_repeat_article_lines"] += article in basket
            value = quantity * cents
            basket[article] += value
            counts["retained_lines"] += 1
            counts["gross_paid_sales_cents"] += value
    counts["source_tickets"] = len(timestamps)
    counts["retained_tickets"] = len(baskets)
    counts["excluded_tickets_without_paid_sale_lines"] = len(timestamps) - len(baskets)
    return baskets, timestamps, items, dict(counts)


def write_transactions(stream, batch, client, values):
    total = sum(value for _, value in values)
    stream.write(json.dumps(dict(batch=batch, client=client, values=values, tu=total),
                            separators=(",", ":")) + "\n")
    return total


def convert(source, target):
    targets = {name: target / file for name, file in (
        ("full", "bakery_sales_hourly.jsonl"), ("sample", "bakery_sales_benchmark.jsonl"),
        ("items", "item_codes.json"), ("manifest", "manifest.json"))}
    if any(path.exists() for path in targets.values()):
        raise FileExistsError(f"output already exists: {target}")
    src_hash = checksum(source)
    baskets, timestamps, items, counts = read_sales(source)
    if checksum(source) != src_hash:
        raise ValueError("source changed while reading")
    ordered = sorted(baskets, key=lambda ticket: (timestamps[ticket], ticket))
    first, last = (timestamps[ticket] for ticket in (ordered[0], ordered[-1]))
    origin = first.replace(hour=0, minute=0, second=0, microsecond=0)
    first_batch = int((first - origin).total_seconds() // 3600) + 1
    first_end = first_batch + WIDTH - 1
    last_end = first_end + UPDATES
    codes = {item: i for i, item in enumerate(sorted(items), 1)}
    target.mkdir(parents=True, exist_ok=True)
    sizes, sample_clients, active_hours = Counter(), Counter(), Counter()
    initial_tu = 0
    with targets["full"].open("x", encoding="utf-8", newline="\n") as full_stream, \
            targets["sample"].open("x", encoding="utf-8", newline="\n") as sample_stream:
        for ticket in ordered:
            timestamp = timestamps[ticket]
            batch = int((timestamp - origin).total_seconds() // 3600) + 1
            client = int.from_bytes(sha256(f"{SEED}|{ticket}".encode("ascii")).digest()[:8], "big") % CLIENTS
            values = sorted((codes[item], utility) for item, utility in baskets[ticket].items())
            full_tu = write_transactions(full_stream, batch, client, values)
            sizes[len(values)] += 1
            active_hours[batch] += 1
            if batch <= last_end:
                write_transactions(sample_stream, batch, client, values)
                sample_clients[client] += 1
            if batch <= first_end:
                initial_tu += full_tu
    targets["items"].write_text(json.dumps({code: name for name, code in codes.items()},
                                           ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    max_batch = max(active_hours)
    thresholds = {str(Decimal(ratio)*100): int((Decimal(ratio)*initial_tu).to_integral_value(
        rounding=ROUND_CEILING)) for ratio in RATIOS}
    manifest = dict(
        source=dict(path=str(source.resolve()), sha256=src_hash),
        processing=dict(basket_key="ticket_number", utility="positive quantity times positive unit price in euro cents",
                        article_policy="sum cents for repeated articles in the same ticket",
                        hour_policy="local civil hour as recorded, timezone unspecified",
                        partition="SHA256 of '0|ticket_number', big-endian first eight bytes modulo 4",
                        simulated_clients=CLIENTS, seed=SEED),
        audit=counts, distinct_articles=len(codes), basket_size_counts=dict(sorted(sizes.items())),
        max_basket_size=max(sizes), mean_distinct_items_per_basket=sum(
            size*count for size, count in sizes.items())/len(ordered),
        time=dict(batch_1_local_hour=origin.isoformat(), first_retained_timestamp=first.isoformat(),
                  last_retained_timestamp=last.isoformat(), first_batch=first_batch, last_batch=max_batch,
                  observed_hour_span=max_batch-first_batch+1, active_hours=len(active_hours),
                  empty_hours_in_span=max_batch-first_batch+1-len(active_hours)),
        benchmark=dict(width=WIDTH, stride=1, first_end=first_end, last_end=last_end,
                       first_window_start_local_hour=(origin+timedelta(hours=first_batch-1)).isoformat(),
                       first_window_last_local_hour=(origin+timedelta(hours=first_end-1)).isoformat(),
                       max_length=5, max_period=60, candidates_per_window_budget=500000,
                       first_window_tickets=sum(n for hour, n in active_hours.items() if hour <= first_end),
                       first_window_total_utility_cents=initial_tu, initial_min_utility_cents_by_percent=thresholds,
                       sample_tickets=sum(sample_clients.values()), sample_tickets_per_client=[
                           sample_clients[i] for i in range(CLIENTS)]),
        files={key: dict(path=path.name, sha256=checksum(path)) for key, path in targets.items() if key != "manifest"})
    targets["manifest"].write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("source", type=Path)
    cli.add_argument("output", type=Path)
    args = cli.parse_args()
    convert(args.source, args.output)
