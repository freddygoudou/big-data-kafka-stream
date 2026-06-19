package ma.enset.consumer;


import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class ClickCountConsumer {

    // Stockage en mémoire des compteurs par utilisateur
    private final Map<String, Long> clickCounts = new ConcurrentHashMap<>();

    @KafkaListener(topics = "click-counts", groupId = "click-consumer-group")
    public void consume(ConsumerRecord<String, String> record) {
        String userId = record.key();
        long count    = Long.parseLong(record.value());
        clickCounts.put(userId, count);
    }

    public Map<String, Long> getClickCounts() {
        return clickCounts;
    }

    public long getTotalClicks() {
        return clickCounts.values().stream().mapToLong(Long::longValue).sum();
    }
}