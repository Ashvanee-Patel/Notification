package Notification.NotificationService.controller;

import Notification.NotificationService.CustomerProducer;
import Notification.NotificationService.dto.CustomerEvent;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/customers")
@RequiredArgsConstructor
public class CustomerController {

    private final CustomerProducer producer;

    @PostMapping("/send")
    public String sendMessage(
            @RequestBody CustomerEvent event) {

        producer.send(event);

        return "Message Published";
    }
}