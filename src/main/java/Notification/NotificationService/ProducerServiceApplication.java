package Notification.NotificationService;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;

@SpringBootApplication
public class ProducerServiceApplication {

	public static void main(String[] args) {
        System.out.println("Hello Ashvanee");
		SpringApplication.run(ProducerServiceApplication.class, args);
	}

    @Bean
    public NewTopic customerTopic() {
        return TopicBuilder.name("customer-topic").partitions(1).replicas(1).build();
    }


}
