package com.example.kafka_demo.service;

import com.example.kafka_demo.entity.Order;

public interface OrderService {
    Order getOrderById(Long id);

    Order createOrder(Order order);

    Order updateOrder(Long id, Order order);

    void deleteOrder(Long id);
}
