package com.example.kafka_demo.service.impl;

import com.example.kafka_demo.entity.Order;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class NotificationService {

    public void sendOrderNotification(String change, Order order) {
        log.info("Notification sent: order {} was {}", order.getId(), change);
    }
}
