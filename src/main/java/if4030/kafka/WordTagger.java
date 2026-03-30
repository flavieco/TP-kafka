package if4030.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;

import java.io.BufferedReader;
import java.io.FileReader;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public final class WordTagger {

    public static final String INPUT_TOPIC  = "words-stream";
    public static final String OUTPUT_TOPIC = "tagged-words-stream";
    public static final String LEXIQUE_PATH = "Lexique383.tsv";

    static final Map<String, String> lemmes     = new HashMap<>();
    static final Map<String, String> categories = new HashMap<>();

    static void loadLexique() throws Exception {
        final Map<String, Double> maxFreq = new HashMap<>();
        final BufferedReader reader = new BufferedReader(new FileReader(LEXIQUE_PATH));
        reader.readLine(); // skip header
        String line;
        while ((line = reader.readLine()) != null) {
            final String[] cols = line.split("\t");
            if (cols.length < 10) continue;
            final String forme = cols[0].toLowerCase();
            final String lemme = cols[2].toLowerCase();
            final String categ = cols[3];
            double freq;
            try { freq = Double.parseDouble(cols[9]); }
            catch (NumberFormatException e) { freq = 0; }

            if (!maxFreq.containsKey(forme) || freq > maxFreq.get(forme)) {
                maxFreq.put(forme, freq);
                lemmes.put(forme, lemme);
                categories.put(forme, categ);
            }
        }
        reader.close();
        System.out.println("Lexique chargé : " + lemmes.size() + " entrées");
    }

    static Properties streamsConfig() {
        final Properties props = new Properties();
        props.putIfAbsent(StreamsConfig.APPLICATION_ID_CONFIG,            "word-tagger");
        props.putIfAbsent(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG,         "localhost:9092");
        props.putIfAbsent(StreamsConfig.STATESTORE_CACHE_MAX_BYTES_CONFIG, 0);
        props.putIfAbsent(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG,   Serdes.StringSerde.class);
        props.putIfAbsent(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.putIfAbsent(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,        "earliest");
        return props;
    }

    static void createWordTaggerStream(final StreamsBuilder builder) {
        final KStream<String, String> source = builder.stream(INPUT_TOPIC);

        source.map((key, word) -> {
            final String lemme = lemmes.getOrDefault(word, word);
            final String categ = categories.getOrDefault(word, "unknown");
            return KeyValue.pair(categ, lemme);
        }).to(OUTPUT_TOPIC);
    }

    public static void main(final String[] args) throws Exception {
        loadLexique();

        final Properties props = streamsConfig();

        final StreamsBuilder builder = new StreamsBuilder();
        createWordTaggerStream(builder);
        final KafkaStreams streams = new KafkaStreams(builder.build(), props);
        final CountDownLatch latch = new CountDownLatch(1);

        Runtime.getRuntime().addShutdownHook(new Thread("word-tagger-shutdown-hook") {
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