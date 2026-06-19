package ma.enset.weatherstreams;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.*;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.logging.Logger;

@Configuration
public class WeatherStream {

    private static final Logger log = Logger.getLogger(WeatherStream.class.getName());

    private static final String INPUT_TOPIC  = "weather-data";
    private static final String OUTPUT_TOPIC = "station-averages";

    @Bean
    public KStream<String, String> buildWeatherStream(StreamsBuilder builder) {

        WeatherRecordSerde weatherSerde = new WeatherRecordSerde();

        KStream<String, String> rawStream = builder.stream(
                INPUT_TOPIC,
                Consumed.with(Serdes.String(), Serdes.String())
        );

        KStream<String, WeatherRecord> keyedStream = rawStream
                .filter((key, value) -> {
                    try {
                        String[] parts = value.split(",");
                        if (parts.length != 3) return false;
                        double tempC = Double.parseDouble(parts[1].trim());
                        return tempC > 30.0;
                    } catch (Exception e) {
                        log.warning("Message mal formé ignoré : " + value);
                        return false;
                    }
                })
                .map((key, value) -> {
                    String[] parts   = value.split(",");
                    String station   = parts[0].trim();
                    double tempC     = Double.parseDouble(parts[1].trim());
                    double humidity  = Double.parseDouble(parts[2].trim());
                    double tempF     = (tempC * 9.0 / 5.0) + 32;
                    return new org.apache.kafka.streams.KeyValue<>(station, new WeatherRecord(tempF, humidity));
                });

        KGroupedStream<String, WeatherRecord> groupedStream = keyedStream.groupByKey(
                Grouped.with(Serdes.String(), weatherSerde)
        );

        KTable<String, WeatherRecord> aggregated = groupedStream.aggregate(
                WeatherRecord::new,
                (station, newRecord, accumulator) -> {
                    accumulator.totalTemperatureFahrenheit += newRecord.totalTemperatureFahrenheit;
                    accumulator.totalHumidity += newRecord.totalHumidity;
                    accumulator.count++;
                    return accumulator;
                },
                Materialized.with(Serdes.String(), weatherSerde)
        );

        aggregated.toStream()
                .mapValues((station, record) -> station + " : " + record.toString())
                .to(OUTPUT_TOPIC, Produced.with(Serdes.String(), Serdes.String()));

        return rawStream;
    }
}
