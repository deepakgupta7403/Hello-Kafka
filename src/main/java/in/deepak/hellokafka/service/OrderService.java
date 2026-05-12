package in.deepak.hellokafka.service;

import in.deepak.hellokafka.dto.CreateOrderRequest;
import in.deepak.hellokafka.model.OrderEvent;
import in.deepak.hellokafka.model.OrderStatus;
import in.deepak.hellokafka.producer.OrderEventProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class OrderService {

    private final OrderEventProducer producer;

    /** Single order: validate -> map to event -> publish. */
    public OrderEvent createOrder(CreateOrderRequest req) {
        OrderEvent event = OrderEvent.builder()
                .orderId(UUID.randomUUID().toString())
                .customerId(req.getCustomerId())
                .product(req.getProduct())
                .quantity(req.getQuantity())
                .amount(req.getAmount())
                .status(OrderStatus.CREATED)
                .occurredAt(Instant.now())
                .build();
        producer.publish(event);
        return event;
    }

    public OrderEvent cancelOrder(String orderId, String customerId) {
        OrderEvent event = OrderEvent.builder()
                .orderId(orderId)
                .customerId(customerId)
                .status(OrderStatus.CANCELLED)
                .occurredAt(Instant.now())
                .build();
        producer.publish(event);
        return event;
    }

    /**
     * Publish {@code count} orders inside a single Kafka transaction —
     * either every event is visible to read_committed consumers or none of
     * them are. Useful for showing the exactly-once / atomic-fanout pattern.
     */
    public List<OrderEvent> createBulkOrdersAtomically(CreateOrderRequest base, int count) {
        List<OrderEvent> events = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            events.add(OrderEvent.builder()
                    .orderId(UUID.randomUUID().toString())
                    .customerId(base.getCustomerId())
                    .product(base.getProduct())
                    .quantity(base.getQuantity())
                    .amount(base.getAmount())
                    .status(OrderStatus.CREATED)
                    .occurredAt(Instant.now())
                    .build());
        }
        producer.publishAllInTransaction(events);
        return events;
    }
}
