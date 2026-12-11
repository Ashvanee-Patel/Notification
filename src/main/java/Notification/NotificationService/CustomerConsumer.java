package Notification.NotificationService;

import Notification.NotificationService.dto.CustomerEvent;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class CustomerConsumer {

    @KafkaListener(
            topics = "customer-topic",
            groupId = "customer-group")
    public void consume(CustomerEvent event) {

        System.out.println("Received Event");
        System.out.println(event);
        // send email / SMS / push notification here
    }
}