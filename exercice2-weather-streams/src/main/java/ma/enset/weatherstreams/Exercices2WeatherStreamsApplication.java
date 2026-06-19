package ma.enset.weatherstreams;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@SpringBootApplication
@EnableKafkaStreams
public class Exercices2WeatherStreamsApplication {

    public static void main(String[] args) {
        SpringApplication.run(Exercices2WeatherStreamsApplication.class, args);
    }

}
