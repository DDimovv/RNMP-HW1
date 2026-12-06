package mk.ukim.finki.rnmp.hw1;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.util.OutputTag;

import java.time.Duration;

public class EthTransfersJob {
    public static void main(String[] args) throws Exception {
        String bootstrap = Common.bootstrap(args);
        String offsetsName = Common.stringArg(args, "--offsets", "latest");
        OffsetsInitializer offsets = Common.startingOffsets(args);
        long oooSeconds = Common.longArg(args, "--ooo", 30);
        long windowMin = Common.longArg(args, "--window-min", 5);
        long slideMin = Common.longArg(args, "--slide-min", 1);
        double whaleFactor = Common.doubleArg(args, "--whale-factor", 200);
        long silenceSec = Common.longArg(args, "--silence-s", 90);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        // Snapshot all state every 10 s. Without checkpointing, a failed job is not restarted.
        env.enableCheckpointing(10_000);

        WatermarkStrategy<TransferEvent> watermarks = WatermarkStrategy
                .<TransferEvent>forBoundedOutOfOrderness(Duration.ofSeconds(oooSeconds))
                .withTimestampAssigner((event, kafkaTs) -> event.timestamp)
                .withIdleness(Duration.ofSeconds(10));

        DataStream<TransferEvent> transfers = env.fromSource(
                Common.transferSource(bootstrap, "hw1-eth-" + offsetsName, offsets), watermarks, "token_transfers");

        // anonymous subclass ({}) so Flink can capture the generic type
        OutputTag<TransferEvent> lateTag = new OutputTag<>("too-late") {};

        SingleOutputStreamOperator<String> stats = transfers
                .keyBy(e -> e.token)
                .window(SlidingEventTimeWindows.of(Duration.ofMinutes(windowMin), Duration.ofMinutes(slideMin)))
                .sideOutputLateData(lateTag)
                .aggregate(new TokenStats.SumAndCount(), new TokenStats.AddWindowInfo());

        stats.print();
        stats.sinkTo(Common.stringSink(bootstrap, "token-stats"));
        stats.getSideOutput(lateTag).map(e -> "  TOO LATE, sent to side output: " + e).print();
        stats.getSideOutput(lateTag)
                .map(e -> String.format(java.util.Locale.ROOT,
                        "{\"token\":\"%s\",\"symbol\":\"%s\",\"amount\":%.2f,\"tx\":\"%s\",\"block\":%d,"
                                + "\"time\":%d,\"arrival\":%d}",
                        e.token, e.symbol, e.amount, e.tx, e.block, e.timestamp, e.arrivalTime))
                .sinkTo(Common.stringSink(bootstrap, "token-late"));

        DataStream<String> alerts = transfers
                .keyBy(e -> e.token)
                .process(new WhaleDetector(whaleFactor, silenceSec * 1000));

        alerts.print();
        alerts.sinkTo(Common.stringSink(bootstrap, "token-alerts"));

        env.execute("HW1 - ETH token transfers (offsets=" + offsetsName + ", ooo=" + oooSeconds + "s)");
    }
}
