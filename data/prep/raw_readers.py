"""Preserve basket boundaries, source clocks and additive nonnegative utilities."""
from collections import Counter
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP
import argparse
import csv
import gzip
import hashlib
import json
from pathlib import Path
import sys

PROJECT = Path(__file__).resolve().parents[2]
RAW = PROJECT/"DataSet"/"real_raw"


def file_hash(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        for b in iter(lambda:f.read(1024*1024), b""):
            h.update(b)
    return h.hexdigest()


def identifier(value):
    if value is None:
        return ""
    if isinstance(value, float):
        if value != value:
            return ""
        if value.is_integer():
            return str(int(value))
    return str(value).strip()


def source_clock(value):
    if hasattr(value, "to_pydatetime"):
        value = value.to_pydatetime()
    if not isinstance(value, datetime):
        value = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if value.tzinfo is not None:
        value = value.astimezone(timezone.utc).replace(tzinfo=None)
    return value


def money(value, scale):
    value = Decimal(str(value))
    if not value.is_finite() or value < 0:
        raise ValueError("nonnegative finite monetary value required")
    exact = value*scale
    result = int(exact.to_integral_value(rounding=ROUND_HALF_UP))
    return result, int(exact != result)


def add(baskets, key, group, stamp, item, amount):
    if key not in baskets:
        baskets[key] = dict(key=key, group=group, first=stamp, last=stamp, values={}, lines=0)
    entry = baskets[key]
    if entry["group"] != group:
        raise ValueError("one basket assigned to multiple client keys")
    entry["first"] = min(entry["first"], stamp)
    entry["last"] = max(entry["last"], stamp)
    entry["values"][item] = entry["values"].get(item, 0)+amount
    entry["lines"] += 1


def complete_journey():
    import pyreadr
    path = RAW/"complete_journey"/"transactions.rds"
    frame = pyreadr.read_r(str(path))[None]
    required = ["store_id", "basket_id", "product_id", "quantity", "sales_value", "transaction_timestamp"]
    positions = [frame.columns.get_loc(x) for x in required]
    baskets = {}
    counts = Counter()
    scale = 1000000
    for row in frame.itertuples(index=False, name=None):
        counts["source_rows"] += 1
        store, basket, item, qty, value, stamp = [row[i] for i in positions]
        store, basket, item = map(identifier, (store, basket, item))
        try:
            quantity = Decimal(str(qty))
            if not store or not basket or not item or not quantity.is_finite() or quantity <= 0:
                raise ValueError()
            stamp = source_clock(stamp)
            amount, rounded = money(value, scale)
        except (ValueError, TypeError, ArithmeticError):
            counts["excluded_invalid_or_nonpositive_quantity_or_negative_sale"] += 1
            continue
        counts["rounded_to_microcurrency_rows"] += rounded
        counts["kept_rows"] += 1
        counts["zero_utility_rows"] += int(amount == 0)
        add(baskets, store+"/"+basket, store, stamp, item, amount)
    return baskets, dict(counts), dict(path=str(path), sha256=file_hash(path), scale=scale,
        client_key="store_id; deterministic store groups simulate clients",
        utility="sales_value directly; NOT multiplied by quantity; rounded to 1e-6 monetary unit",
        time_policy="published transaction_timestamp clock; aware values converted to UTC; no geographic timezone inferred",
        source_columns={str(k):str(v) for k, v in frame.dtypes.items()}, rows_loaded=len(frame))


def online_retail():
    import openpyxl
    path = RAW/"online_retail_ii"/"online_retail_II.xlsx"
    book = openpyxl.load_workbook(path, read_only=True, data_only=True)
    baskets = {}
    counts = Counter()
    signatures = {}
    scale = 1000000
    for sheet in book:
        stream = sheet.iter_rows(values_only=True)
        header = next(stream)
        names = {identifier(name).lower():i for i, name in enumerate(header)}
        positions = [names[x] for x in ("invoice", "stockcode", "quantity", "invoicedate", "price", "country")]
        customer = names.get("customer id")
        local = {}
        line_hashes = {}
        for row in stream:
            if not any(x is not None for x in row):
                counts["blank_rows"] += 1
                continue
            counts["source_rows"] += 1
            invoice, item, qty, stamp, price, country = [row[i] for i in positions]
            invoice, item, country = identifier(invoice), identifier(item), identifier(country) or "UNKNOWN"
            if invoice.upper().startswith("C"):
                counts["excluded_cancellation_rows"] += 1
                continue
            try:
                q, p = Decimal(str(qty)), Decimal(str(price))
                if not invoice or not item or not q.is_finite() or q <= 0:
                    raise ValueError()
                stamp = source_clock(stamp)
                amount, rounded = money(q*p, scale)
                if not p.is_finite() or p < 0:
                    raise ValueError()
            except (ValueError, TypeError, ArithmeticError):
                counts["excluded_invalid_or_nonpositive_quantity_or_negative_price"] += 1
                continue
            counts["rounded_to_microcurrency_rows"] += rounded
            counts["positive_sales_rows_before_overlap_dedup"] += 1
            counts["zero_utility_rows_before_overlap_dedup"] += int(amount == 0)
            add(local, invoice, country, stamp, item, amount)
            # Compare the WHOLE invoice multiset across sheets. Do not remove
            # genuine repeated lines within an invoice.
            canonical = (invoice, item, str(q.normalize()), str(p.normalize()), stamp.isoformat(), country,
                       identifier(row[customer]) if customer is not None else "")
            fingerprint = hashlib.sha256(json.dumps(canonical, ensure_ascii=False).encode()).digest()
            line_hashes.setdefault(invoice, []).append(fingerprint)
        for invoice, entry in local.items():
            signature = hashlib.sha256(b"".join(sorted(line_hashes[invoice]))).hexdigest()
            if invoice in baskets:
                if signatures[invoice] != signature:
                    raise ValueError("Conflicting overlapping invoice %s; do not silently merge"%invoice)
                counts["overlap_duplicate_invoices_removed"] += 1
                counts["overlap_duplicate_sales_rows_removed"] += entry["lines"]
            else:
                baskets[invoice] = entry
                signatures[invoice] = signature
    book.close()
    counts["kept_rows"] = sum(x["lines"] for x in baskets.values())
    return baskets, dict(counts), dict(path=str(path), sha256=file_hash(path), scale=scale,
        client_key="Country; deterministic country groups simulate clients; not store ownership",
        utility="Quantity * Price; no assumed fixed unit price; 1e-6 GBP units; zero prices retained",
        time_policy="published naive invoice clock; no geographic timezone inferred",
        dedup_policy="identical complete invoice multisets across annual sheets removed; conflicts abort",
        item_policy="all valid StockCode values retained, including service/auxiliary codes; no product-description filter")


def yoochoose():
    path = RAW/"yoochoose_buys"/"yoochoose-buys.dat"
    baskets = {}
    counts = Counter()
    with path.open(encoding="utf-8-sig", newline="") as stream:
        for row in csv.reader(stream):
            counts["source_rows"] += 1
            if len(row) != 5:
                raise ValueError("invalid buy record")
            session, stamp, item, price, quantity = row
            p, q = int(price), int(quantity)
            if p < 0 or q < 0:
                counts["excluded_negative_price_or_quantity"] += 1
                continue
            stamp = source_clock(stamp)
            counts["kept_rows"] += 1
            counts["zero_utility_rows"] += int(p*q == 0)
            counts["zero_quantity_event_rows_retained"] += int(q == 0)
            add(baskets, session, session, stamp, item, p*q)
    return baskets, dict(counts), dict(path=str(path), sha256=file_hash(path), scale=1,
        client_key="purchase Session ID; deterministic simulated clients, not real organizations",
        utility="published anonymized Item Price * Quantity; encoded units; zero-quantity logged buy events retained with zero utility and presence",
        transaction_policy="all buy events in one session form an inferred purchase basket, closed at last buy time; no order ID available",
        time_policy="ISO timestamps normalized to UTC")


def write_prepared(name, baskets, counts, metadata, target, hours):
    first = min(e["last"] for e in baskets.values())
    last = max(e["last"] for e in baskets.values())
    anchor = first.replace(hour=0, minute=0, second=0, microsecond=0)+timedelta(days=1)
    stop = anchor+timedelta(hours=hours)
    chosen = sorted((e for e in baskets.values() if anchor <= e["last"] < stop), key=lambda e:(e["last"], e["key"]))
    assert last >= stop, "source must cover the entire selected interval"
    path = target/(name+".jsonl.gz")
    per_hour = Counter()
    group_counts = Counter()
    lengths = []
    with gzip.open(path, "wt", encoding="utf-8", newline="\n") as out:
        for entry in chosen:
            batch = int((entry["last"]-anchor).total_seconds()//3600)+1
            per_hour[batch] += 1
            group_counts[entry["group"]] += 1
            lengths.append(len(entry["values"]))
            out.write(json.dumps(dict(key=entry["key"], client_key=entry["group"], batch=batch,
                                      timestamp=entry["last"].isoformat(),
                                      values=sorted(entry["values"].items())), separators=(",", ":"))+"\n")
    metadata.update(dataset=name, counts=counts, total_clean_baskets=len(baskets),
        clean_timestamp_min=first.isoformat(), clean_timestamp_max=last.isoformat(),
        basket_close_policy="last line/event timestamp; never split a basket at an hour boundary",
        cross_hour_baskets=sum(e["first"].replace(minute=0, second=0, microsecond=0) != e["last"].replace(minute=0, second=0, microsecond=0) for e in baskets.values()),
        anchor=anchor.isoformat(), selected_end_exclusive=stop.isoformat(), selected_hours=hours,
        selection="first full calendar day after earliest clean basket, followed by consecutive hours; no timestamp compression",
        selected_baskets=len(chosen), selected_lines=sum(e["lines"] for e in chosen),
        selected_items=len({i for e in chosen for i in e["values"]}), selected_client_keys=len(group_counts),
        selected_mean_length=sum(lengths)/len(lengths), selected_max_length=max(lengths),
        selected_empty_hours=hours-len(per_hour), hourly_baskets={str(h):per_hour[h] for h in range(1, hours+1)},
        client_key_baskets=dict(group_counts), prepared_path=str(path.resolve()), prepared_sha256=file_hash(path))
    return metadata


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--output", type=Path, required=True)
    p.add_argument("--hours", type=int, default=192)
    args = p.parse_args()
    target = args.output.resolve()
    target.mkdir(parents=True, exist_ok=False)
    manifest = dict(hours=args.hours, prepare_source_sha256=file_hash(Path(__file__)), datasets=[])
    downloaded = json.loads((RAW/"download_manifest.json").read_text(encoding="utf-8"))
    expected = {f["path"]:f["sha256"] for d in downloaded["datasets"] for f in d["files"]}
    for name, reader in (("complete_journey", complete_journey), ("online_retail_ii", online_retail), ("yoochoose_buys", yoochoose)):
        print("READ "+name, flush=True)
        baskets, counts, metadata = reader()
        assert metadata["sha256"] == expected[str(Path(metadata["path"]))], "raw source hash changed"
        metadata = write_prepared(name, baskets, counts, metadata, target, args.hours)
        manifest["datasets"].append(metadata)
        (target/"preparation_manifest.json").write_text(json.dumps(manifest, ensure_ascii=False, indent=2)+"\n", encoding="utf-8")
        print("PREPARED %s baskets=%d items=%d interval=%s..%s"%(name, metadata["selected_baskets"], metadata["selected_items"], metadata["anchor"], metadata["selected_end_exclusive"]), flush=True)
        del baskets


if __name__ == "__main__":
    main()
