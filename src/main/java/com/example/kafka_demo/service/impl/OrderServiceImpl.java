package com.example.kafka_demo.service.impl;

import com.example.kafka_demo.entity.Order;
import com.example.kafka_demo.repository.OrderRepository;
import com.example.kafka_demo.service.OrderService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.web.server.ResponseStatusException;

@Service
@Transactional
@Slf4j
public class OrderServiceImpl implements OrderService {
    private final OrderRepository orderRepository;
    private final NotificationService notificationService;
    private final PaymentService paymentService;

    public OrderServiceImpl(
            OrderRepository orderRepository,
            NotificationService notificationService,
            PaymentService paymentService) {
        this.orderRepository = orderRepository;
        this.notificationService = notificationService;
        this.paymentService = paymentService;
    }

    @Override
    @Transactional(readOnly = true)
    public Order getOrderById(Long id) {
        log.info("Fetching order with id: {}", id);
        return findOrderById(id);
    }

    @Override
    public Order createOrder(Order order) {
        log.info("Creating order: {}", order);
        order.setId(null);
        Order createdOrder = orderRepository.save(order);
        notificationService.sendOrderNotification("created", createdOrder);
        paymentService.processPayment(createdOrder);
        return createdOrder;
    }

    @Override
    public Order updateOrder(Long id, Order order) {
        log.info("Updating order with id: {}", id);
        Order existingOrder = findOrderById(id);
        existingOrder.setProduct(order.getProduct());
        existingOrder.setQuantity(order.getQuantity());
        existingOrder.setPrice(order.getPrice());
        Order updatedOrder = orderRepository.save(existingOrder);
        notificationService.sendOrderNotification("updated", updatedOrder);
        paymentService.processPayment(updatedOrder);
        return updatedOrder;
    }

    @Override
    public void deleteOrder(Long id) {
        log.info("Deleting order with id: {}", id);
        Order order = findOrderById(id);
        orderRepository.delete(order);
        notificationService.sendOrderNotification("deleted", order);
    }

    private Order findOrderById(Long id) {
        log.info("Searching for order with id: {}", id);
        return orderRepository.findById(id)
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND, "Order not found with id: " + id));
    }
}
