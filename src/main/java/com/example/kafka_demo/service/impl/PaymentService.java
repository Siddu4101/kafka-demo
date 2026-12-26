package com.example.kafka_demo.service.impl;

import com.example.kafka_demo.entity.Order;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class PaymentService {

    public void processPayment(Order order) {
        log.info("Payment process started for order {}", order.getId());
    }
}
