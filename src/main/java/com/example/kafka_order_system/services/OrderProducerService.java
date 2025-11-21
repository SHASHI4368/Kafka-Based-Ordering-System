package com.example.kafka_order_system.services;

import com.example.kafka.avro.Order;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.Random;
import java.util.concurrent.CompletableFuture;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderProducerService {

    private final KafkaTemplate<String, Order> kafkaTemplate;

    @Value("${kafka.topics.orders}")
    private String ordersTopic;

    private final Random random = new Random();

    public void sendOrder(String orderId, String product) {
        float price = 10 + (100 * random.nextFloat()); // Random price between 10-110

        Order order = Order.newBuilder()
                .setOrderId(orderId)
                .setProduct(product)
                .setPrice(price)
                .build();

        log.info("Sending order: {}", order);

        CompletableFuture<SendResult<String, Order>> future =
                kafkaTemplate.send(ordersTopic, orderId, order);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Order sent successfully: {} with offset: {}",
                        orderId, result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send order: {}", orderId, ex);
            }
        });
    }

    public void sendMultipleOrders(int count) {
        String[] products = {"Laptop", "Phone", "Tablet", "Monitor", "Keyboard", "Mouse"};

        for (int i = 1; i <= count; i++) {
            String orderId = "ORD-" + (1000 + i);
            String product = products[random.nextInt(products.length)];
            sendOrder(orderId, product);

            try {
                Thread.sleep(500); // Small delay between messages
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }
}
