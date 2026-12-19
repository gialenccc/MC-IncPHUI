package hourly;

import ca.pfv.spmf.algorithms.frequentpatterns.HUP_Stream.AlgoHUP_Stream;
import ca.pfv.spmf.algorithms.frequentpatterns.hui_miner.AlgoPHM;
import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;

public final class Benchmark {
    public record Transaction(int hour, int total, int[] items, int[] utilities) {}
    public record Pattern(int[] items, long utility, BitSet hours, int maxGap) {}

    private record Input(List<Transaction> rows, int[] offsets) {
        List<Transaction> at(int hour) {
            return rows.subList(offsets[hour], offsets[hour + 1]);
        }
    }

    private record Case(int width, int firstEnd, int lastEnd, int threshold, int maxGap, int maxLength) {}

    public static void main(String[] args) throws IOException {
        String method = args[0];
        Case test = new Case(Integer.parseInt(args[1]), Integer.parseInt(args[2]), Integer.parseInt(args[3]),
                Integer.parseInt(args[4]), Integer.parseInt(args[5]), Integer.parseInt(args[6]));
        Input input = readInput(Path.of(args[7]), test.lastEnd);
        int warmups = Integer.parseInt(args[9]);
        for (int run = 0; run < warmups; run++) {
            run(method, test, input, null);
        }
        try (BufferedWriter output = Files.newBufferedWriter(Path.of(args[8]))) {
            run(method, test, input, output);
        }
        // Keep the process alive until the harness has read its Windows peak working set.
        System.out.println("done");
        System.in.read();
    }

    private static Input readInput(Path path, int lastHour) throws IOException {
        List<Transaction> rows = new ArrayList<>();
        int[] offsets = new int[lastHour + 2];
        int hour = 1;
        try (BufferedReader reader = Files.newBufferedReader(path)) {
            String line;
            while ((line = reader.readLine()) != null) {
                String[] fields = line.split("\t");
                int nextHour = Integer.parseInt(fields[0]);
                if (nextHour < hour || nextHour > lastHour) {
                    throw new IllegalArgumentException("invalid input hour: " + nextHour);
                }
                while (hour < nextHour) {
                    offsets[++hour] = rows.size();
                }
                rows.add(new Transaction(nextHour, Integer.parseInt(fields[1]), numbers(fields[2]), numbers(fields[3])));
            }
        }
        while (hour <= lastHour) {
            offsets[++hour] = rows.size();
        }
        return new Input(rows, offsets);
    }

    private static int[] numbers(String field) {
        return Arrays.stream(field.split(" ")).mapToInt(Integer::parseInt).toArray();
    }

    private static void run(String method, Case test, Input input, BufferedWriter output) throws IOException {
        switch (method) {
            case "PHM-hour" -> runPhm(test, input, output);
            case "HUPM_Stream-hour" -> runHup(test, input, output);
            default -> throw new IllegalArgumentException("unknown baseline: " + method);
        }
    }

    private static void runPhm(Case test, Input input, BufferedWriter output) throws IOException {
        for (int end = test.firstEnd; end <= test.lastEnd; end++) {
            long started = System.nanoTime();
            int start = end - test.width + 1;
            List<Pattern> patterns = new ArrayList<>();
            AlgoPHM miner = new AlgoPHM();
            miner.mine(input.rows, input.offsets[start], input.offsets[end + 1], start, test.width,
                    test.threshold, test.maxGap, test.maxLength, patterns::add);
            record(output, start, end, started, miner.candidateCount, -1, patterns);
        }
    }

    private static void runHup(Case test, Input input, BufferedWriter output) throws IOException {
        long started = System.nanoTime();
        AlgoHUP_Stream miner = new AlgoHUP_Stream();
        miner.win_size = test.width;
        miner.initialize(test.threshold, test.maxLength);
        for (int hour = test.firstEnd - test.width + 1; hour <= test.lastEnd; hour++) {
            int start = hour - test.width + 1;
            boolean update = hour > test.firstEnd;
            if (update) {
                started = System.nanoTime();
            }
            int expiredSize = update ? input.at(start - 1).size() : 0;
            miner.acceptHour(input.at(hour), hour, expiredSize, hour >= test.firstEnd);
            if (hour >= test.firstEnd) {
                List<Pattern> patterns = miner.periodicPatterns(start, test.width, test.maxGap);
                record(output, start, hour, started, miner.candidateCount, miner.result_table.size(), patterns);
            }
        }
    }

    private static void record(BufferedWriter output, int start, int end, long started,
                               int candidates, int huis, List<Pattern> patterns) throws IOException {
        long elapsed = System.nanoTime() - started;
        if (output == null) {
            return;
        }
        output.write("W\t" + start + "\t" + end + "\t" + elapsed + "\t" + candidates + "\t" + huis);
        output.newLine();
        for (Pattern pattern : patterns) {
            output.write("P\t" + pattern.utility + "\t" + pattern.maxGap);
            for (int item : pattern.items) {
                output.write("\t" + item);
            }
            output.write("\t|");
            for (int hour = pattern.hours.nextSetBit(0); hour >= 0; hour = pattern.hours.nextSetBit(hour + 1)) {
                output.write("\t" + hour);
            }
            output.newLine();
        }
    }
}
