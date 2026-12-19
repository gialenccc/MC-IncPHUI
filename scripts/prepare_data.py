"""Prepare hourly transaction JSONL streams from raw public dataset files."""

import argparse
from datetime import datetime, timedelta
import hashlib
import json
from pathlib import Path
import subprocess
import sys

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from data.prep import raw_readers

# 21-day (504-hour) segment start anchors matching the paper experiments.
LONG_SEGMENTS = {
    "complete_journey": [
        ("complete_journey_s1", "2017-01-02T00:00:00"),
        ("complete_journey_s2", "2017-05-03T00:00:00"),
        ("complete_journey_s3", "2017-09-01T00:00:00"),
    ],
    "online_retail_ii": [
        ("online_retail_ii_s1", "2009-12-02T00:00:00"),
        ("online_retail_ii_s2", "2010-08-04T00:00:00"),
        ("online_retail_ii_s3", "2011-04-07T00:00:00"),
        ("online_retail_ii_a21", "2010-08-25T00:00:00"),
    ],
    "yoochoose_buys": [
        ("yoochoose_buys_s1", "2014-04-02T00:00:00"),
        ("yoochoose_buys_s2", "2014-08-12T00:00:00"),
        ("yoochoose_buys_s3", "2014-09-02T00:00:00"),
    ],
}


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def assign_client(client_key, clients=4, seed=0):
    payload = f"{seed}|{client_key}".encode("utf-8")
    return int.from_bytes(hashlib.sha256(payload).digest()[:8], "big") % clients


def write_segment(baskets, anchor_iso, out_path, hours=504, clients=4, seed=0):
    anchor = datetime.fromisoformat(anchor_iso)
    stop = anchor + timedelta(hours=hours)
    chosen = sorted(
        (e for e in baskets.values() if anchor <= e["last"] < stop),
        key=lambda e: (e["last"], e["key"]),
    )
    item_codes = sorted({item for e in chosen for item in e["values"]})
    code_to_id = {code: idx + 1 for idx, code in enumerate(item_codes)}

    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8", newline="\r\n") as out:
        for entry in chosen:
            batch = int((entry["last"] - anchor).total_seconds() // 3600) + 1
            cid = assign_client(entry["group"], clients=clients, seed=seed)
            values = sorted((code_to_id[item], util) for item, util in entry["values"].items())
            tu = sum(util for _, util in values)
            row = {"batch": batch, "client": cid, "values": values, "tu": tu}
            out.write(json.dumps(row, separators=(",", ":")) + "\n")
    print(f"Wrote {out_path} ({len(chosen)} baskets)")


def main():
    sources = json.loads((REPO_ROOT / "data" / "sources.json").read_text(encoding="utf-8"))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "raw_dir",
        type=Path,
        help="Directory containing <dataset>/<filename> raw source files",
    )
    parser.add_argument("out_dir", type=Path, help="Output directory for prepared JSONL files")
    parser.add_argument(
        "--datasets",
        nargs="+",
        choices=sorted(sources.keys()),
        default=sorted(sources.keys()),
        help="Subset of datasets to prepare (default: all)",
    )
    parser.add_argument(
        "--skip-hash-check",
        action="store_true",
        help="Skip raw file SHA-256 verification against data/sources.json",
    )
    args = parser.parse_args()

    raw_dir = args.raw_dir.resolve()
    out_dir = args.out_dir.resolve()
    out_dir.mkdir(parents=True, exist_ok=True)
    raw_readers.RAW = raw_dir

    for dataset in args.datasets:
        spec = sources[dataset]
        src_path = raw_dir / dataset / spec["name"]
        if not src_path.exists():
            raise FileNotFoundError(f"Missing raw file: {src_path}")
        if not args.skip_hash_check:
            actual = sha256_file(src_path)
            if actual != spec["sha256"]:
                raise ValueError(
                    f"SHA-256 mismatch for {src_path}: got {actual}, expected {spec['sha256']}"
                )

        if dataset in ("bakery_sales", "purchases"):
            script = REPO_ROOT / "data" / "prep" / f"{dataset}.py"
            subprocess.run(
                [sys.executable, "-B", str(script), str(src_path), str(out_dir / dataset)],
                check=True,
            )
            continue

        loader = {
            "complete_journey": raw_readers.complete_journey,
            "online_retail_ii": raw_readers.online_retail,
            "yoochoose_buys": raw_readers.yoochoose,
        }[dataset]
        baskets, _, _ = loader()
        for seg_name, anchor_iso in LONG_SEGMENTS[dataset]:
            write_segment(baskets, anchor_iso, out_dir / f"{seg_name}.jsonl")


if __name__ == "__main__":
    main()
