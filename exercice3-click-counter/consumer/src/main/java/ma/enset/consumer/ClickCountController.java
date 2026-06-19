package ma.enset.consumer;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/clicks")
public class ClickCountController {

    private final ClickCountConsumer clickCountConsumer;

    public ClickCountController(ClickCountConsumer clickCountConsumer) {
        this.clickCountConsumer = clickCountConsumer;
    }

    /**
     * GET /clicks/count
     * Retourne le nombre de clics par utilisateur ET le total global.
     */
    @GetMapping("/count")
    public ResponseEntity<Map<String, Object>> getClickCounts() {

        // Comptage par utilisateur
        Map<String, Object> response = new HashMap<>(clickCountConsumer.getClickCounts().entrySet().stream()
                .collect(java.util.stream.Collectors.toMap(
                        Map.Entry::getKey,
                        Map.Entry::getValue
                )));

        // Total global
        response.put("totalClicks", clickCountConsumer.getTotalClicks());

        return ResponseEntity.ok(response);
    }
}
