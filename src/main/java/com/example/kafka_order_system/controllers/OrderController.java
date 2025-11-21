package com.example.kafka_order_system.controllers;

import com.example.kafka_order_system.services.OrderProducerService;
import com.example.kafka_order_system.services.PriceAggregationService;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
public class OrderController {

    private final OrderProducerService producerService;
    private final PriceAggregationService aggregationService;

    @PostMapping("/send")
    public ResponseEntity<String> sendOrder(
            @RequestParam String orderId,
            @RequestParam String product) {
        producerService.sendOrder(orderId, product);
        return ResponseEntity.ok("Order sent: " + orderId);
    }

    @PostMapping("/send-batch")
    public ResponseEntity<String> sendBatch(@RequestParam(defaultValue = "10") int count) {
        producerService.sendMultipleOrders(count);
        return ResponseEntity.ok("Sent " + count + " orders");
    }

    @GetMapping("/statistics")
    public ResponseEntity<Map<String, Object>> getStatistics() {
        Map<String, Object> stats = new HashMap<>();
        stats.put("runningAverage", aggregationService.getRunningAverage());
        stats.put("count", aggregationService.getCount());
        stats.put("sum", aggregationService.getSum());
        return ResponseEntity.ok(stats);
    }

    @PostMapping("/reset")
    public ResponseEntity<String> reset() {
        aggregationService.reset();
        return ResponseEntity.ok("Statistics reset");
    }
}