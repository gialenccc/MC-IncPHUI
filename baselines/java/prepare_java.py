"""Generate hour-aware Java adapters for PHM and HUP_Stream."""

import argparse
from pathlib import Path
import subprocess


HERE = Path(__file__).resolve().parent
SPMF = HERE / "upstream/spmf/ca/pfv/spmf"
PHM = SPMF / "algorithms/frequentpatterns/hui_miner"
HUP = HERE / "upstream/HUP_Stream"
CLASSES = HERE / "build/classes"
HUP_COMMIT = "8cfc19d1f2e664743cb09ac82312747329832edf"
HUP_FILES = ("AlgoHUP_Stream.java", "Batch_tuple.java", "Eitemset.java",
             "Element_UtilityList.java", "UtilityList.java")


def replace(source, old, new, count=1):
    if source.count(old) != count:
        raise ValueError(f"unexpected upstream code for {old!r}")
    return source.replace(old, new)


def region(source, start, end, replacement):
    first = source.index(start)
    last = source.index(end, first)
    return source[:first] + replacement + source[last:]


def phm_source():
    source = (PHM / "AlgoPHM.java").read_text(encoding="utf-8")
    source = source.replace("import ca.pfv.spmf.tools.MemoryLogger;", """import ca.pfv.spmf.tools.MemoryLogger;
import hourly.Benchmark.Pattern;
import hourly.Benchmark.Transaction;
import java.util.Arrays;
import java.util.BitSet;
import java.util.function.Consumer;""")
    source = replace(source, "\tint databaseSize = 0;", """\tint databaseSize = 0;
    private int[] positions;
    private int width;
    private Consumer<Pattern> output;""")
    source = region(source, "\tpublic void runAlgorithm(", "\t\t// reset maximum", """    public void mine(List<Transaction> rows, int from, int to, int first, int width,
                     int minUtility, int maxPeriodicity, int maxLength, Consumer<Pattern> output)
            throws IOException {
        this.width = width;
        this.output = output;
        this.positions = new int[to - from];
        this.maximumLength = maxLength;
        this.ENABLE_ESCP = false;
        int minPeriodicity = 0, minAveragePeriodicity = 0, maxAveragePeriodicity = Integer.MAX_VALUE;
""")
    source = region(source, "\t\twriter = new BufferedWriter", "\t\t//  We create a  map to store the TWU",
                    "")
    source = region(source, "\t\tBufferedReader myInput = null;", "\t\t\t\t\t// get the current TWU", """        long sumOfTransactionLength = 0;
        databaseSize = 0;
        for (int row = from; row < to; row++) {
            Transaction txn = rows.get(row);
            int position = txn.hour() - first + 1;
            positions[databaseSize++] = position;
            int transactionUtility = txn.total();
            int[] items = txn.items();
            sumOfTransactionLength += items.length;
            for (int item : items) {
""")
    source = replace(source, "databaseSize - itemInfo.lastSeenTransaction", "position - itemInfo.lastSeenTransaction", 2)
    source = replace(source, "itemInfo.lastSeenTransaction = databaseSize;", "itemInfo.lastSeenTransaction = position;")
    source = region(source, "\t\t} catch (Exception e)", "\t\t// **** PHM ***********\n\t\tfor(Entry", """        supportPruningThreshold = 0;

""")
    source = replace(source, "int periodicity = position - itemInfo.lastSeenTransaction;\n\t\t\t\n", "int periodicity = width - itemInfo.lastSeenTransaction;\n\t\t\t\n")
    source = region(source, "\t\ttry {\n\t\t\t// prepare object for reading", "\t\t\t\t// Copy the transaction", """        int tid = 0;
        for (int row = from; row < to; row++) {
                Transaction txn = rows.get(row);
                int[] items = txn.items();
                int[] utilityValues = txn.utilities();

""")
    source = replace(source, "Integer.parseInt(items[i])", "items[i]")
    source = replace(source, "Integer.parseInt(utilityValues[i])", "utilityValues[i]")
    source = region(source, "\t\t} catch (Exception e)", "\t\t// **** Release the memory", "")
    source = replace(source, "\t\twriter.close();\n", "")
    source = region(source, "\t/**\n\t * Run a variation", "\t/**\n\t * This is the recursive method", """    private int compareItems(int item1, int item2) {
        int compare = Long.compare(mapItemToTWU.get(item1), mapItemToTWU.get(item2));
        return compare == 0 ? Integer.compare(item1, item2) : compare;
    }

""")
    source = replace(source, "int lastTid = -1;  // IMPORTANT BECAUSE TIDS STARTS AT ZERO...!!", "int lastPosition = 0;")
    source = replace(source, "ex.tid - lastTid", "positions[ex.tid] - lastPosition", 2)
    source = replace(source, "lastTid = ex.tid;", "lastPosition = positions[ex.tid];", 2)
    source = replace(source, "int periodicity = (databaseSize-1) - lastTid;  // Need -1 because tids starts at zero", """if (pxyUL.elements.isEmpty()) {
            return null;
        }
        int periodicity = width - lastPosition;""")
    source = replace(source, "ex.iutils + ey.iutils - e.iutils", "ex.iutils - e.iutils + ey.iutils")
    return region(source, "\t\tphuiCount++;", "\n\t/**\n\t * Print statistics", """        phuiCount++;
        int[] items = Arrays.copyOf(prefix, prefixLength + 1);
        items[prefixLength] = utilityList.item;
        Arrays.sort(items);
        BitSet hours = new BitSet(width);
        for (Element element : utilityList.elements) {
            hours.set(positions[element.tid] - 1);
        }
        output.accept(new Pattern(items, utilityList.sumIutils, hours, utilityList.largestPeriodicity));
    }

""")


def hup_source():
    source = (HUP / "AlgoHUP_Stream.java").read_text(encoding="utf-8")
    source = source.replace("import java.util.*;", """import java.util.*;
import hourly.Benchmark.Pattern;
import hourly.Benchmark.Transaction;""")
    source = replace(source, "    private List<Integer> TU = new ArrayList<Integer>();", """    private final Map<Integer, Integer> transactionUtilities = new HashMap<>();
    private final Map<Integer, Integer> transactionHours = new HashMap<>();
    private int firstTid = 1;
    private int nextTid = 1;
    private int maxLength;
    private boolean ready;
""")
    source = replace(source, "Map<Integer, Integer> mapItemToTWU;", "Map<Integer, Long> mapItemToTWU;")
    source = region(source, "    public void runAlgorithm(", "    //使用字典序升序", """    public void initialize(int minutil, int maxLength) {
        MemoryLogger.getInstance().reset();
        this.minutil = minutil;
        this.maxLength = maxLength;
        mapItemToTWU = new HashMap<>();
        mapItemToUtilityList = new HashMap<>();
        listOfUtilityLists = new ArrayList<>();
    }

    public void acceptHour(List<Transaction> batch, int hour, int expiredSize, boolean fullWindow)
            throws IOException {
        candidateCount = 0;
        if (ready) {
            processOldBatch(hour - win_size, firstTid + expiredSize);
        }
        miningProcessnewbatch(batch, hour, fullWindow);
        ready = fullWindow;
    }

    public List<Pattern> periodicPatterns(int start, int width, int maxGap) {
        List<Pattern> found = new ArrayList<>();
        for (Eitemset entry : result_table.values()) {
            BitSet hours = new BitSet(width);
            int previous = 0, gap = 0;
            for (Batch_tuple batch : entry.Batch_elements) {
                int position = batch.bid - start + 1;
                if (position < 1 || position > width) {
                    throw new IllegalStateException("stale HUPM_Stream batch " + batch.bid);
                }
                hours.set(position - 1);
                gap = Math.max(gap, position - previous);
                previous = position;
            }
            gap = Math.max(gap, width - previous);
            if (previous > 0 && gap <= maxGap) {
                found.add(new Pattern(entry.items, entry.sumUtility, hours, gap));
            }
        }
        return found;
    }

""")
    source = replace(source, "int compare = mapItemToTWU.get(item1) - mapItemToTWU.get(item2);", "int compare = Long.compare(mapItemToTWU.get(item1), mapItemToTWU.get(item2));")
    source = replace(source, "return (compare == 0) ? item1 - item2 : compare;", "return compare == 0 ? Integer.compare(item1, item2) : compare;")
    source = replace(source, "public void processOldBatch(int oldestBatch)", "private void processOldBatch(int oldestBatch, int firstActiveTid)")
    source = replace(source, "        int OldBatchTid = (oldestBatch - 1) * batch_size + 1;\n", "")
    source = replace(source, "< OldBatchTid + batch_size", "< firstActiveTid")
    source = replace(source, "TU.get(elementFind.tid - 1)", "transactionUtilities.get(elementFind.tid)")
    source = replace(source, "        Iterator iter = result_table.entrySet().iterator();", """        for (int tid = firstTid; tid < firstActiveTid; tid++) {
            transactionUtilities.remove(tid);
            transactionHours.remove(tid);
        }
        firstTid = firstActiveTid;
        Iterator<Map.Entry<String, Eitemset>> iter = result_table.entrySet().iterator();""")
    source = replace(source, "            Map.Entry entry = (Map.Entry) iter.next();\n            String itemset = (String) entry.getKey();\n            Eitemset bitemset = (Eitemset) entry.getValue();", "            Eitemset bitemset = iter.next().getValue();")
    source = region(source, "    public void miningProcessnewbatch(", "            // for each item, we add", """    private void miningProcessnewbatch(List<Transaction> newBatch, int hour, boolean fullWindow)
            throws IOException {
        int tid = nextTid;
        for (Transaction transaction : newBatch) {
            int[] items = transaction.items();
            int[] utilityValues = transaction.utilities();
            int transactionUtility = transaction.total();
            transactionUtilities.put(tid, transactionUtility);
            transactionHours.put(tid, hour);
""")
    source = replace(source, "Integer item = Integer.parseInt(items[i]);", "int item = items[i];")
    source = replace(source, "Integer twu = mapItemToTWU.get(item);", "Long twu = mapItemToTWU.get(item);")
    source = replace(source, "twu = transactionUtility;", "twu = (long) transactionUtility;")
    source = replace(source, "Integer.parseInt(utilityValues[i])", "utilityValues[i]")
    source = replace(source, "        if (currentBatch >= win_size) {", "        nextTid = tid;\n        if (fullWindow) {")
    source = replace(source, "&& temp.sumIutils != 0", "&& !temp.elements.isEmpty()")
    source = replace(source, "            MaxTid = tid;", """            if (listULForRecursion.isEmpty()) {
                return;
            }
            MaxTid = tid - firstTid;""")
    source = replace(source, "[ele.tid]", "[ele.tid - firstTid]", 14)
    source = replace(source, '            System.out.println("效用列表当中项的数量为：" + listULForRecursion.size());\n', "")
    source = replace(source, "if (X.sumIutils + X.sumRutils >= minutil)", "if (prefix.length + 1 < maxLength && X.sumIutils + X.sumRutils >= minutil)")
    source = replace(source, "ex.Nu + Y.Nu - ex.Pu", "ex.Nu - ex.Pu + Y.Nu")
    return replace(source, "new Eitemset(utilityList, utility, batch_size)", "new Eitemset(itemset, utilityList, utility, transactionHours::get)")


def hup_result_source():
    source = (HUP / "Eitemset.java").read_text(encoding="utf-8")
    source = replace(source, "    long sumUtility;", "    long sumUtility;\n    int[] items;")
    source = replace(source, "public Eitemset(UtilityList culList, long utility, int batchsize) {", """public Eitemset(int[] items, UtilityList culList, long utility,
                    java.util.function.IntUnaryOperator hourOf) {
        this.items = items;""")
    return region(source, "            int batch_number = 0;", "            //判断", "            int batch_number = hourOf.applyAsInt(element.tid);\n")


def build(spmf_root=None, hup_root=None):
    global SPMF, PHM, HUP
    if spmf_root is not None:
        SPMF = Path(spmf_root).resolve()
        if (SPMF / "ca/pfv/spmf").is_dir():
            SPMF = SPMF / "ca/pfv/spmf"
        PHM = SPMF / "algorithms/frequentpatterns/hui_miner"
    if hup_root is not None:
        HUP = Path(hup_root).resolve()
    generated = HERE / "build/generated"
    generated.mkdir(parents=True, exist_ok=True)
    CLASSES.mkdir(parents=True, exist_ok=True)
    adaptations = {
        "AlgoPHM.java": phm_source(),
        "AlgoHUP_Stream.java": hup_source(),
        "Eitemset.java": hup_result_source(),
    }
    for name, code in adaptations.items():
        (generated / name).write_text(code, encoding="utf-8")
    sources = [
        *(generated / name for name in adaptations),
        HERE / "Benchmark.java",
        PHM / "UtilityListPHM.java",
        PHM / "Element.java",
        SPMF / "tools/MemoryLogger.java",
        *(HUP / name for name in HUP_FILES if name not in adaptations),
    ]
    subprocess.run(["javac", "-encoding", "UTF-8", "-d", str(CLASSES), *map(str, sources)], check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spmf", type=Path, help="Path to SPMF source root (containing ca/pfv/spmf)")
    parser.add_argument("--hup-stream", type=Path, help="Path to HUP_Stream source directory")
    args = parser.parse_args()
    build(spmf_root=args.spmf, hup_root=args.hup_stream)


if __name__ == "__main__":
    main()
