package kafka.project;

import java.util.Properties;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.KTable;
import org.apache.kafka.streams.kstream.Materialized;

//This is the Kafka stream, it counts the number of times a game has been purchased and prints it
//It is very basic but demonstrates kafka stream's ability to process moving data for analytic purposes
public class KafkaAnalyticStream {

    public static void main(String[] args) {

        //creating properties for kafka streams
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "orders-stream-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.COMMIT_INTERVAL_MS_CONFIG, 1000); // commit every second
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 2);

        //creating the kafka stream builder
        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> ordersStream = builder.stream("orders");

        //Print fancy title header so analytics are easier to read
        System.out.println();
        System.out.println();
        System.out.println("---------------================ Chris' Game Analytics ================---------------");
        System.out.flush();

        //using maping to count how many times a game has been ordered
        KStream<String, String> gameKeyedStream = ordersStream
                .map((key, value) -> {
                    String[] parts = value.split(",", 2);
                    String game = parts.length > 1 ? parts[1] : "unknown";
                    return new KeyValue<>(game, value); // game title as the key

                });
        KTable<String, Long> gameOrderCounts = gameKeyedStream
                .groupByKey()
                .count(Materialized.as("game-order-counts-store"));

        //printing out how many times given game has been purchased each time it is purchased
        gameOrderCounts.toStream()
                .foreach((game, count) -> System.out.println("Game: " + game + " | Orders: " + count));
                System.out.flush();

        //creating and starting the actual kafka stream
        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        streams.start();

    }
}