package com.example.kafka_order_system.services;

import com.example.kafka.avro.Order;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicInteger;

@Service
@RequiredArgsConstructor
@Slf4j
public class OrderConsumerService {

    private final KafkaTemplate<String, Order> kafkaTemplate;
    private final PriceAggregationService aggregationService;

    @Value("${kafka.topics.dlq}")
    private String dlqTopic;

    // Simulate failure counter for demo
    private final AtomicInteger messageCount = new AtomicInteger(0);

    @KafkaListener(
            topics = "${kafka.topics.orders}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void consumeOrder(
            @Payload Order order,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            @Header(KafkaHeaders.OFFSET) long offset) {

        try {
            log.info("Received order: {} from offset: {}", order, offset);

            // Simulate temporary failure for demo (every 5th message fails temporarily)
            int count = messageCount.incrementAndGet();
            if (count % 5 == 0 && count % 10 != 0) {
                log.warn("Simulating temporary failure for order: {}", order.getOrderId());
                throw new RuntimeException("Simulated temporary failure");
            }

            // Simulate permanent failure (every 10th message)
            if (count % 10 == 0) {
                log.error("Simulating permanent failure for order: {}", order.getOrderId());
                throw new PermanentProcessingException("Simulated permanent failure for order: " + order.getOrderId());
            }

            // Process the order - update running average
            aggregationService.addPrice(order.getPrice());

            log.info("✓ Order processed successfully. Running average: {}",
                    String.format("%.2f", aggregationService.getRunningAverage()));

        } catch (PermanentProcessingException e) {
            log.error("Permanent failure processing order: {}. Sending to DLQ", order.getOrderId());
            sendToDLQ(order, e.getMessage());
            // Don't rethrow - we handled it by sending to DLQ

        } catch (Exception e) {
            log.error("Temporary failure processing order: {}. Will retry", order.getOrderId(), e);
            // Rethrow to trigger retry mechanism
            throw e;
        }
    }

    private void sendToDLQ(Order order, String errorMessage) {
        try {
            log.info("📤 Sending to DLQ: Order ID={}, Product={}, Price={}, Error: {}",
                    order.getOrderId(), order.getProduct(), order.getPrice(), errorMessage);
            kafkaTemplate.send(dlqTopic, order.getOrderId().toString(), order);
        } catch (Exception e) {
            log.error("Failed to send message to DLQ", e);
        }
    }

    // Custom exception for permanent failures
    public static class PermanentProcessingException extends RuntimeException {
        public PermanentProcessingException(String message) {
            super(message);
        }
    }
}