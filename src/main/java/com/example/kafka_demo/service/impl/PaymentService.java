package com.example.kafka_demo.service.impl;

import com.example.kafka_demo.entity.Order;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import static com.example.kafka_demo.config.KafkaConfig.ORDER_TOPIC;

@Service
@Slf4j
public class PaymentService {

    @KafkaListener(topics = ORDER_TOPIC, groupId = "payment-service")
    public void processPayment(Order order) {
        log.info("Payment process started for order {}", order.getId());
    }
}
