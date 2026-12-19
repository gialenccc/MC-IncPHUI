# MC-IncPHUI

Reference implementation for *Mining Periodic High-Utility Itemsets from Distributed Streams by Reusing Candidate Statistics across Windows and Search Branches*.

## Repository layout

- `mc_incphui/`: Core Python implementation (standard library only, Python 3.8+).
  - `ordered_server.py`: MC-IncPHUI coordinator with compact snapshot cache, bitmap routing, expired-mask pruning, budgeted pair summaries, and sibling-assisted screening rules (`Off`, `Separate`, `Cover`, `Joint`, `Cross`, `Subset`, `Tight`).
  - `combined_server.py` / `lazy_server.py`: Coordinator variants for cache policy comparisons (`compact`, `snapshot`, `rolling`, `lazy`).
  - `engine.py`: Sliding-window drivers for the `Rebuild`, `IndexInc`, and `StatInc` baselines.
  - `vertical_oracle.py`: Centralized exact vertical transaction-intersection verifier.
- `scripts/`: Command-line runners for single-process streams (`run_stream.py`), multi-process IPC over OS pipes (`run_multiprocess.py`), and dataset preparation (`prepare_data.py`).
- `data/`: Preprocessed Online Retail II 504-hour streams (`S2`, `S3`, `A21`), stream parameters (`configs.json`), and raw dataset specs (`sources.json`).
- `results/`: Summary CSV tables for the main paper and supplementary experiments.
- `baselines/java/`: Hour-aware Java adapters for centralized external baselines (`PHM-hour` and `HUPM_Stream-hour`).

## Quick start

The mining code only requires Python 3.8+ (no third-party packages). Run from the repository root:

```bash
# Run MC-IncPHUI (Tight screening) on Online Retail II S2 with exact verification
python scripts/run_stream.py --stream S2 --method MC-IncPHUI --rule Tight --updates 5 --verify

# Compare screening rules on S3 or A21
python scripts/run_stream.py --stream S3 --method MC-IncPHUI --rule Subset --updates 5 --verify
python scripts/run_stream.py --stream A21 --method MC-IncPHUI --rule Joint --updates 5 --verify

# Run internal baselines (Rebuild, IndexInc, StatInc)
python scripts/run_stream.py --stream S2 --method StatInc --updates 5 --verify
python scripts/run_stream.py --stream S2 --method IndexInc --updates 2 --verify

# Multi-process coordinator + K client processes over local OS pipes
python scripts/run_multiprocess.py --stream S2 --method MC-IncPHUI --clients 4 --updates 5
```

Each window prints one JSON line containing pattern count, deterministic SHA-256 digest of the output patterns, candidate count, client queries, uplink/downlink payload bytes, and wall-clock time. Passing `--verify` checks every window against the independent centralized oracle in `mc_incphui/vertical_oracle.py`.

Notes on script options:
- `run_stream.py --policy lazy` runs the cache-policy ablation server (no pair summaries or sibling screening, corresponding to `--rule Off`).
- `run_multiprocess.py` runs the base MC-IncPHUI protocol without sibling screening (equivalent to `run_stream.py --rule Off`, matching Table 13).

## Datasets

Three transformed 504-hour Online Retail II extracts (`S2`, `S3`, `A21`) derived from the UCI Online Retail II dataset (Chen, 2012, CC BY 4.0) are included under `data/` so the scripts can be run immediately.

Raw source files for the five benchmark datasets are not redistributed here. To prepare them locally:

1. Install the optional preprocessing dependencies:

```bash
pip install -r requirements.txt
```

2. Download the original datasets and place them under `raw_data/<dataset_key>/<filename>` matching `data/sources.json`:
   - `complete_journey/transactions.rds`: [completejourney](https://github.com/bradleyboehmke/completejourney/tree/5b5d06192b9856edd04e4d405787af2f2e4a1fef/data)
   - `online_retail_ii/online_retail_II.xlsx`: [UCI Online Retail II](https://archive.ics.uci.edu/dataset/502/online+retail+ii)
   - `yoochoose_buys/yoochoose-buys.dat`: [RecSys 2015 / Zenodo mirror](https://zenodo.org/records/7412233)
   - `bakery_sales/Bakery sales.csv`: [Bakery sales](https://github.com/ibaburbek/bakery_sales_pbi)
   - `purchases/purchases.csv`: [Retail Hero Uplift](https://huggingface.co/datasets/pytorch-lifestream/retailhero-uplift/tree/main/data)

3. Run the preparation script:

```bash
python scripts/prepare_data.py raw_data prepared_data
```

You can then run any prepared stream with `--input`, for example:

```bash
python scripts/run_stream.py --stream Y --input prepared_data/yoochoose_buys_s2.jsonl --method MC-IncPHUI --updates 10
```

## Java baselines

See `baselines/java/README.md` for instructions on building the centralized `PHM-hour` (SPMF) and `HUPM_Stream-hour` adapters using a local JDK.

## License

This repository is released under the MIT License (see `LICENSE`). Third-party datasets and upstream Java baseline implementations remain under their respective licenses.
