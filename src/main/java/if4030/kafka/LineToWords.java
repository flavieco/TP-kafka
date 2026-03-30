package if4030.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;

import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public final class LineToWords {

    public static final String INPUT_TOPIC  = "lines-stream";
    public static final String OUTPUT_TOPIC = "words-stream";

    static final Pattern WORD_PATTERN = Pattern.compile("[\\p{IsAlphabetic}-]+");

    static Properties streamsConfig() {
        final Properties props = new Properties();
        props.putIfAbsent(StreamsConfig.APPLICATION_ID_CONFIG,            "line-to-words");
        props.putIfAbsent(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,         "localhost:9092");
        props.putIfAbsent(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        props.putIfAbsent(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,   Serdes.StringSerde.class);
        props.putIfAbsent(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.putIfAbsent(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,        "earliest");
        return props;
    }

    static void createLineToWordsStream(final StreamsBuilder builder) {
        final KStream<String, String> source = builder.stream(INPUT_TOPIC);

        source.flatMapValues(line ->
            Arrays.stream(line.toLowerCase().split("\\s+"))
                  .filter(w -> WORD_PATTERN.matcher(w).matches())
                  .collect(Collectors.toList())
        ).to(OUTPUT_TOPIC);
    }

    public static void main(final String[] args) {
        final Properties props = streamsConfig();

        final StreamsBuilder builder = new StreamsBuilder();
        createLineToWordsStream(builder);
        final KafkaStreams streams = new KafkaStreams(builder.build(), props);
        final CountDownLatch latch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread("line-to-words-shutdown-hook") {
            @Override
            public void run() {
                streams.close();
                latch.countDown();
            }
        });

        try {
            streams.start();
            latch.await();
        } catch (final Throwable e) {
            System.exit(1);
        }
        System.exit(0);
    }
}