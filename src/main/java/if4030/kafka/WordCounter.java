package if4030.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.CountDownLatch;

public final class WordCounter {

    public static final String INPUT_TOPIC   = "tagged-words-stream";
    public static final String COMMAND_TOPIC = "command-topic";

    static final Set<String> IGNORED = Set.of(
        "ART", "PRE", "CON", "PRO:per", "PRO:pos", "PRO:dem",
        "PRO:rel", "PRO:int", "PRO:ind", "unknown"
    );

    static Properties consumerConfig() {
        final Properties props = new Properties();
        props.putIfAbsent(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,        "localhost:9092");
        props.putIfAbsent(ConsumerConfig.GROUP_ID_CONFIG,                 "word-counter-3");
        props.putIfAbsent(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,        "earliest");
        props.putIfAbsent(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,   StringDeserializer.class);
        props.putIfAbsent(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        return props;
    }

    static void displayTop20(final Map<String, Map<String, Integer>> counts) {
        counts.forEach((categ, wordMap) -> {
            System.out.println("\n=== " + categ + " ===");
            wordMap.entrySet().stream()
                .sorted(Map.Entry.<String, Integer>comparingByValue().reversed())
                .limit(20)
                .forEach(e -> System.out.println("  " + e.getKey() + " : " + e.getValue()));
        });
    }

    public static void main(final String[] args) {
        final Properties props = consumerConfig();

        // catégorie -> (lemme -> count)
        final Map<String, Map<String, Integer>> counts = new HashMap<>();

        final CountDownLatch latch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread("word-counter-shutdown-hook") {
            @Override
            public void run() {
                latch.countDown();
            }
        });

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Arrays.asList(INPUT_TOPIC, COMMAND_TOPIC));

            while (latch.getCount() > 0) {
                final ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(200));
                for (final ConsumerRecord<String, String> record : records) {
                    if (COMMAND_TOPIC.equals(record.topic())) {
                        if ("END".equals(record.value())) {
                            displayTop20(counts);
                            System.exit(0);
                        }
                    } else {
                        final String categ = record.key();
                        final String lemme = record.value();
                        if (categ != null && !IGNORED.contains(categ)) {
                            counts.computeIfAbsent(categ, k -> new HashMap<>())
                                  .merge(lemme, 1, Integer::sum);
                        }
                    }
                }
            }
        } catch (final Throwable e) {
            System.exit(1);
        }
        System.exit(0);
    }
}