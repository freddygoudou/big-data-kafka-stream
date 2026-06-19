package ma.enset.textcleaner;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@SpringBootApplication
@EnableKafkaStreams
public class Exercice1TextCleanerApplication {

    public static void main(String[] args) {
        SpringApplication.run(Exercice1TextCleanerApplication.class, args);
    }

}
