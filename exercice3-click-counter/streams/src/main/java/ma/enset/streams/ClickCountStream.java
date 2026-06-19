package ma.enset.streams;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class ClickCountStream {

    private static final String INPUT_TOPIC  = "clicks";
    private static final String OUTPUT_TOPIC = "click-counts";

    @Bean
    public KStream<String, String> buildClickCountStream(StreamsBuilder builder) {

        KStream<String, String> clickStream = builder.stream(
                INPUT_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        // ── Variante 1 : Comptage par utilisateur ───────────────────────────
        KTable<String, Long> countsByUser = clickStream
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .count(Materialized.as("clicks-by-user-store"));

        countsByUser
                .toStream()
                .mapValues(String::valueOf)
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        // ── Variante 2 : Comptage global (clé fixe "total") ─────────────────
        // Décommentez ce bloc et commentez la variante 1 pour un comptage global
        /*
        KTable<String, Long> totalCount = clickStream
                .selectKey((key, value) -> "total")
                .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
                .count(Materialized.as("total-clicks-store"));

        totalCount
                .toStream()
                .mapValues(count -> String.valueOf(count))
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));
        */

        return clickStream;
    }
}