package com.example.kafka_order_system.services;

import com.example.kafka.avro.Order;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Service
@Slf4j
public class DLQConsumerService {

    @KafkaListener(
            topics = "${kafka.topics.dlq}",
            groupId = "dlq-consumer-group"
    )
    public void consumeDLQ(
            @Payload Order order,
            @Header(KafkaHeaders.OFFSET) long offset) {

        log.error("DLQ Message - Order ID: {}, Product: {}, Price: {}, Offset: {}",
                order.getOrderId(), order.getProduct(), order.getPrice(), offset);

        // Here you would typically:
        // 1. Log to a monitoring system
        // 2. Store in a database for manual review
        // 3. Send alerts
        // 4. Implement compensating actions
    }
}