package com.example.kafka_demo.service.impl;

import com.example.kafka_demo.entity.Order;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import static com.example.kafka_demo.config.KafkaConfig.ORDER_TOPIC;

@Service
@Slf4j
public class NotificationService {

    @KafkaListener(topics = ORDER_TOPIC, groupId = "notification-service")
    public void sendOrderNotification(Order order) {
        log.info("Notification sent: order {}: {} ", order.getId(), order);
    }
}
