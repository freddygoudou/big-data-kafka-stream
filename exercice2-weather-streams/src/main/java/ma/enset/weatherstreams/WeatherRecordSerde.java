package ma.enset.weatherstreams;

import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serde;
import org.apache.kafka.common.serialization.Serializer;

/**
 * Serde personnalisé pour sérialiser/désérialiser WeatherRecord en CSV simple.
 * Format : totalTempF,totalHumidity,count
 */
public class WeatherRecordSerde implements Serde<WeatherRecord> {

    @Override
    public Serializer<WeatherRecord> serializer() {
        return (topic, data) -> {
            if (data == null) return null;
            String csv = data.totalTemperatureFahrenheit + ","
                    + data.totalHumidity + ","
                    + data.count;
            return csv.getBytes();
        };
    }

    @Override
    public Deserializer<WeatherRecord> deserializer() {
        return (topic, bytes) -> {
            if (bytes == null) return null;
            String[] parts = new String(bytes).split(",");
            WeatherRecord r = new WeatherRecord();
            r.totalTemperatureFahrenheit = Double.parseDouble(parts[0]);
            r.totalHumidity = Double.parseDouble(parts[1]);
            r.count = Long.parseLong(parts[2]);
            return r;
        };
    }
}