package com.example.kafka_order_system.services;

import lombok.Getter;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

@Service
@Slf4j
public class PriceAggregationService {

    private final AtomicReference<Double> sum = new AtomicReference<>(0.0);
    private final AtomicInteger count = new AtomicInteger(0);

    @Getter
    private volatile double runningAverage = 0.0;

    public synchronized void addPrice(float price) {
        double currentSum = sum.get();
        double newSum = currentSum + price;
        sum.set(newSum);

        int newCount = count.incrementAndGet();
        runningAverage = newSum / newCount;

        log.info("Price added: {}. Count: {}, Sum: {}, Running Average: {}",
                price, newCount, newSum, runningAverage);
    }

    public synchronized void reset() {
        sum.set(0.0);
        count.set(0);
        runningAverage = 0.0;
        log.info("Aggregation reset");
    }

    public int getCount() {
        return count.get();
    }

    public double getSum() {
        return sum.get();
    }
}
