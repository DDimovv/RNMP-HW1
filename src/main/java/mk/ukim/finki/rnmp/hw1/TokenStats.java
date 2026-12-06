package mk.ukim.finki.rnmp.hw1;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

public final class TokenStats {

    private TokenStats() {}

    public static class Stats {
        public String symbol;
        public long count;
        public double sum;
        public double max;

        public Stats() {}

        void accept(double amount) {
            count++;
            sum += amount;
            max = Math.max(max, amount);
        }

        void combine(Stats other) {
            if (symbol == null) symbol = other.symbol;
            count += other.count;
            sum += other.sum;
            max = Math.max(max, other.max);
        }
    }

    /** Accumulator = {count, sum, max}. Runs for every event as it arrives. */
    static class SumAndCount implements AggregateFunction<TransferEvent, Stats, Stats> {

        @Override
        public Stats createAccumulator() {
            return new Stats();
        }

        @Override
        public Stats add(TransferEvent transfer, Stats stats) {
            stats.symbol = transfer.symbol;
            stats.accept(transfer.amount);
            return stats;
        }

        @Override
        public Stats getResult(Stats stats) {
            return stats;
        }

        @Override
        public Stats merge(Stats a, Stats b) {
            a.combine(b);
            return a;
        }
    }

    /** Receives the single pre-aggregated result and adds window metadata. */
    static class AddWindowInfo extends ProcessWindowFunction<Stats, String, String, TimeWindow> {
        @Override
        public void process(String token, Context ctx, Iterable<Stats> results, Collector<String> out) {
            Stats r = results.iterator().next();
            out.collect(String.format(java.util.Locale.ROOT,
                    "{\"token\":\"%s\",\"symbol\":\"%s\",\"window_start\":%d,\"window_end\":%d,"
                            + "\"transfers\":%d,\"volume\":%.2f,\"avg\":%.2f,\"max\":%.2f}",
                    token, r.symbol, ctx.window().getStart(), ctx.window().getEnd(),
                    r.count, r.sum, r.count == 0 ? 0 : r.sum / r.count, r.max));
        }
    }
}
