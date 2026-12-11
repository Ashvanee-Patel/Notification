package Notification.NotificationService;

import Notification.NotificationService.dto.CustomerEvent;
import lombok.RequiredArgsConstructor;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;


@Service
@RequiredArgsConstructor
public class CustomerProducer {


    private final KafkaTemplate<String, CustomerEvent> kafkaTemplate;

    public void send(CustomerEvent event) {

        kafkaTemplate.send("customer-topic", event.getCustomerId().toString(), event)
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        System.out.println("Message sent: " + event);
                    } else {
                        System.err.println("Send failed: " + ex.getMessage());
                    }
                });
    }
}