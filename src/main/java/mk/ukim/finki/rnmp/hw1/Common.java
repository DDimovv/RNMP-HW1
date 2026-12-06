package mk.ukim.finki.rnmp.hw1;

import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.json.JsonDeserializationSchema;

import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import java.io.IOException;

import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;

/** Shared helpers so every demo step stays short and focused on one idea. */
public final class Common {

    public static final String INPUT_TOPIC = "token_transfers";

    private static final DateTimeFormatter HMS =
            DateTimeFormatter.ofPattern("HH:mm:ss").withZone(ZoneId.of("UTC"));

    private Common() {}

    /** localhost:9092 from the IDE, kafka:9093 when the job runs inside Docker. Override with --bootstrap. */
    public static String bootstrap(String[] args) {
        return stringArg(args, "--bootstrap", "localhost:9092");
    }

    public static String stringArg(String[] args, String name, String dflt) {
        for (int i = 0; i < args.length - 1; i++) {
            if (args[i].equals(name)) return args[i + 1];
        }
        return dflt;
    }

    /** Reads a numeric argument such as --ooo 3 */
    public static long longArg(String[] args, String name, long dflt) {
        return Long.parseLong(stringArg(args, name, Long.toString(dflt)));
    }

    public static double doubleArg(String[] args, String name, double dflt) {
        return Double.parseDouble(stringArg(args, name, Double.toString(dflt)));
    }

    public static OffsetsInitializer startingOffsets(String[] args) {
        String offsets = stringArg(args, "--offsets", "latest");
        switch (offsets) {
            case "earliest": return OffsetsInitializer.earliest();
            case "latest":   return OffsetsInitializer.latest();
            default: throw new IllegalArgumentException("--offsets must be earliest or latest, got " + offsets);
        }
    }

    /** Kafka source that turns JSON into TransferEvent objects. */
    public static KafkaSource<TransferEvent> transferSource(String bootstrap, String groupId, OffsetsInitializer offsets) {
        return KafkaSource.<TransferEvent>builder()
                .setBootstrapServers(bootstrap)
                .setTopics(INPUT_TOPIC)
                .setGroupId(groupId)
                .setStartingOffsets(offsets)
                .setDeserializer(new TransferDeserializer())
                .build();
    }

    /** Kafka sink for plain strings (we format JSON ourselves). */
    public static KafkaSink<String> stringSink(String bootstrap, String topic) {
        return KafkaSink.<String>builder()
                .setBootstrapServers(bootstrap)
                .setRecordSerializer(KafkaRecordSerializationSchema.builder()
                        .setTopic(topic)
                        .setValueSerializationSchema(new SimpleStringSchema())
                        .build())
                .build();
    }

    public static String time(long epochMillis) {
        return HMS.format(Instant.ofEpochMilli(epochMillis));
    }

    static class TransferDeserializer implements KafkaRecordDeserializationSchema<TransferEvent> {
        private final JsonDeserializationSchema<TransferEvent> json = new JsonDeserializationSchema<>(TransferEvent.class);

        @Override
        public void open(DeserializationSchema.InitializationContext context) throws Exception {
            json.open(context);
        }

        @Override
        public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<TransferEvent> out) throws IOException {
            TransferEvent e = json.deserialize(record.value());
            e.arrivalTime = System.currentTimeMillis();
            out.collect(e);
        }

        @Override
        public TypeInformation<TransferEvent> getProducedType() {
            return json.getProducedType();
        }
    }
}
