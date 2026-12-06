package mk.ukim.finki.rnmp.hw1;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;

public class WhaleDetector extends KeyedProcessFunction<String, TransferEvent, String> {
    static final double ALPHA = 0.005;
    static final long WARMUP = 100;

    private final double whaleFactor;
    private final long silenceMs;

    private transient ValueState<Double> avgAmount;
    private transient ValueState<Long> seen;
    private transient ValueState<Long> deadline;
    private transient ValueState<String> symbol;

    public WhaleDetector(double whaleFactor, long silenceMs) {
        this.whaleFactor = whaleFactor;
        this.silenceMs = silenceMs;
    }

    @Override
    public void open(OpenContext ctx) {
        avgAmount = getRuntimeContext().getState(new ValueStateDescriptor<>("avg-amount", Double.class));
        seen = getRuntimeContext().getState(new ValueStateDescriptor<>("seen", Long.class));
        deadline = getRuntimeContext().getState(new ValueStateDescriptor<>("deadline", Long.class));
        symbol = getRuntimeContext().getState(new ValueStateDescriptor<>("symbol", String.class));
    }

    @Override
    public void processElement(TransferEvent e, Context ctx, Collector<String> out) throws Exception {
        long n = seen.value() == null ? 0 : seen.value();
        double avg = avgAmount.value() == null ? e.amount : avgAmount.value();
        if (n >= WARMUP && avg > 0 && e.amount > whaleFactor * avg) {
            out.collect(String.format(java.util.Locale.ROOT,
                    "{\"alert\":\"whale\",\"token\":\"%s\",\"symbol\":\"%s\",\"amount\":%.2f,\"avg\":%.2f,"
                            + "\"ratio\":%.1f,\"from\":\"%s\",\"to\":\"%s\",\"tx\":\"%s\",\"block\":%d,\"time\":%d}",
                    ctx.getCurrentKey(), e.symbol, e.amount, avg, e.amount / avg,
                    e.from, e.to, e.tx, e.block, e.timestamp));
        }
        avgAmount.update(avg + ALPHA * (e.amount - avg));
        seen.update(n + 1);
        symbol.update(e.symbol);

        Long pending = deadline.value();
        long newDeadline = Math.max(pending == null ? Long.MIN_VALUE : pending, e.timestamp + silenceMs);
        if (pending == null || newDeadline != pending) {
            if (pending != null) ctx.timerService().deleteEventTimeTimer(pending);
            deadline.update(newDeadline);
            ctx.timerService().registerEventTimeTimer(newDeadline);
        }
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<String> out) throws Exception {
        Long pending = deadline.value();
        if (pending == null || pending != timestamp) return;
        out.collect(String.format(java.util.Locale.ROOT,
                "{\"alert\":\"token_silent\",\"token\":\"%s\",\"symbol\":\"%s\",\"last_transfer\":%d,"
                        + "\"silent_for_s\":%d,\"time\":%d}",
                ctx.getCurrentKey(), symbol.value(), timestamp - silenceMs,
                silenceMs / 1000, timestamp));
        deadline.clear();
    }
}
