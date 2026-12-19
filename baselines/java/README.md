# Centralized Java Baselines

This directory contains the hour-aware benchmark harness (`Benchmark.java`) and source patcher (`prepare_java.py`) used to compare against two centralized Java baselines:

- **PHM-hour**: Adapted from `AlgoPHM` in [SPMF](https://www.philippe-fournier-viger.com/spmf/PHM.php) (GPLv3).
- **HUPM_Stream-hour**: Adapted from [HUP_Stream](https://github.com/limuhangk/HUP_Stream/tree/8cfc19d1f2e664743cb09ac82312747329832edf) (commit `8cfc19d1f2e664743cb09ac82312747329832edf`).

Upstream third-party source files are not bundled in this repository.

Note: `Benchmark.java` and upstream SPMF `AlgoPHM` store utilities and thresholds as 32-bit Java `int` values, matching the Table S12 Bakery Sales and Yoochoose Buys benchmarks. The micro-GBP scaled Online Retail II streams (`S2`, `S3`, `A21`) have thresholds above `Integer.MAX_VALUE` and are not direct inputs to this Java harness.

## Build

1. Obtain the required upstream Java files:
   - From SPMF: `AlgoPHM.java`, `Element.java`, `UtilityListPHM.java`, and `MemoryLogger.java` under `ca/pfv/spmf/...`.
   - From `HUP_Stream` at commit `8cfc19d1f2e664743cb09ac82312747329832edf`: `AlgoHUP_Stream.java`, `Batch_tuple.java`, `Eitemset.java`, `Element_UtilityList.java`, and `UtilityList.java`.
2. Compile the adapted classes with a JDK (`javac` on `PATH`):

```bash
python baselines/java/prepare_java.py --spmf /path/to/spmf --hup-stream /path/to/HUP_Stream
```

Compiled class files are written to `baselines/java/build/classes`.
