package ma.enset.textcleaner;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Produced;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.List;

@Configuration
public class TextCleanerStream {

    private static final String INPUT_TOPIC       = "text-input";
    private static final String CLEAN_TOPIC       = "text-clean";
    private static final String DEAD_LETTER_TOPIC = "text-dead-letter";

    private static final List<String> FORBIDDEN_WORDS = List.of("HACK", "SPAM", "XXX");

    @Bean
    public KStream<String, String> buildTextCleanerStream(StreamsBuilder builder) {

        KStream<String, String> inputStream = builder.stream(
                INPUT_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // Étape 1 : Nettoyage — trim, espaces multiples, majuscules
        KStream<String, String> cleanedStream = inputStream.mapValues(value -> {
            if (value == null) return "";
            return value.trim().replaceAll("\\s+", " ").toUpperCase();
        });

        // Étape 2 : Messages valides → text-clean
        cleanedStream
                .filter((key, value) -> isValid(value))
                .to(CLEAN_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        // Étape 3 : Messages invalides → text-dead-letter
        cleanedStream
                .filter((key, value) -> !isValid(value))
                .to(DEAD_LETTER_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        return inputStream;
    }

    private boolean isValid(String message) {
        if (message == null || message.isEmpty() || message.isBlank()) return false;
        if (message.length() > 100) return false;
        for (String forbidden : FORBIDDEN_WORDS) {
            if (message.contains(forbidden)) return false;
        }
        return true;
    }
}