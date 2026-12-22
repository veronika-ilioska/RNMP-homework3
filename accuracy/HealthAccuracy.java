import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;
import org.apache.kafka.streams.state.KeyValueStore;

public class HealthAccuracy {
    private static final ObjectMapper JSON = new ObjectMapper();

    public static void main(String[] args) {
        Properties config = new Properties();
        config.put(StreamsConfig.APPLICATION_ID_CONFIG, "hw3-health-accuracy-v1");
        config.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, args[0]);
        config.put(StreamsConfig.STATE_DIR_CONFIG, args[1]);
        config.put(StreamsConfig.REPLICATION_FACTOR_CONFIG, 1);
        config.put(StreamsConfig.PROCESSING_GUARANTEE_CONFIG, StreamsConfig.EXACTLY_ONCE_V2);
        config.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000);
        config.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        StreamsBuilder builder = new StreamsBuilder();
        Consumed<String, String> json = Consumed.with(Serdes.String(), Serdes.String());
        KTable<String, String> labels = builder.table("health_data_labels", json);
        KTable<String, String> predictions = builder.table("health_data_predicted", json);

        // Keep the latest label and prediction for each ID. Replays update the match.
        KTable<String, Integer> matches = labels.join(
            predictions,
            (label, prediction) -> binary(label, "label") == binary(prediction, "prediction") ? 1 : 0,
            Materialized.<String, Integer, KeyValueStore<Bytes, byte[]>>as("matches-by-record")
                .withKeySerde(Serdes.String()).withValueSerde(Serdes.Integer())
        );

        matches.groupBy((id, correct) -> KeyValue.pair("overall", correct),
                        Grouped.with(Serdes.String(), Serdes.Integer()))
            .aggregate(
                () -> totals(0, 0),
                (key, correct, previous) -> adjust(previous, 1, correct),
                (key, correct, previous) -> adjust(previous, -1, -correct),
                Materialized.<String, String, KeyValueStore<Bytes, byte[]>>as("accuracy-totals")
                    .withKeySerde(Serdes.String()).withValueSerde(Serdes.String())
            )
            .toStream()
            .peek((key, value) -> System.out.println(value))
            .to("health_data_accuracy", Produced.with(Serdes.String(), Serdes.String()));

        KafkaStreams streams = new KafkaStreams(builder.build(), config);
        Runtime.getRuntime().addShutdownHook(new Thread(streams::close));
        streams.start();
    }

    private static int binary(String json, String field) {
        JsonNode value = parse(json).path(field);
        if (!value.isIntegralNumber() || (value.asInt() != 0 && value.asInt() != 1)) {
            throw new IllegalArgumentException("Expected a binary integer in " + field);
        }
        return value.asInt();
    }

    private static String adjust(String previous, int matchedDelta, int correctDelta) {
        JsonNode current = parse(previous);
        return totals(current.path("matched").asLong() + matchedDelta,
                      current.path("correct").asLong() + correctDelta);
    }

    private static String totals(long matched, long correct) {
        return JSON.createObjectNode()
            .put("matched", matched)
            .put("correct", correct)
            .put("incorrect", matched - correct)
            .put("accuracy", matched == 0 ? 0.0 : (double) correct / matched)
            .toString();
    }

    private static JsonNode parse(String json) {
        try {
            return JSON.readTree(json);
        } catch (JsonProcessingException error) {
            throw new IllegalArgumentException("Expected a JSON record", error);
        }
    }
}
