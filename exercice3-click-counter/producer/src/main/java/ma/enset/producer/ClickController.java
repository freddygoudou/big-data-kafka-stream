package ma.enset.producer;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Controller;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;

@Controller
public class ClickController {

    private static final String CLICKS_TOPIC = "clicks";

    private final KafkaTemplate<String, String> kafkaTemplate;

    public ClickController(KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }


    @PostMapping("/click")
    @ResponseBody
    public String handleClick(@RequestParam(defaultValue = "user1") String userId) {
        kafkaTemplate.send(CLICKS_TOPIC, userId, "click");
        return "OK";
    }
}
