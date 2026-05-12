package in.deepak.hellokafka.consumer;

import in.deepak.hellokafka.model.OrderEvent;
import in.deepak.hellokafka.model.OrderStatus;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

/**
 * Main order consumer.
 *
 * Features demonstrated:
 *  - Typed payload binding (Spring Kafka converts JSON -> OrderEvent)
 *  - Header injection (offset, partition, key, custom headers)
 *  - Manual acknowledgment (we ack only after work succeeds)
 *  - Exceptions propagate to {@code DefaultErrorHandler} -> retry -> DLT
 */
@Slf4j
@Component
public class OrderEventConsumer {

    @KafkaListener(
            topics = "${app.kafka.topics.orders}",
            groupId = "hello-kafka-orders",
            containerFactory = "orderListenerContainerFactory")
    public void onOrderEvent(
            @Payload OrderEvent event,
            @Header(KafkaHeaders.RECEIVED_KEY) String key,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(name = "trace-id", required = false) String traceId,
            Acknowledgment ack) {

        log.info("[orders] key={} partition={} offset={} traceId={} event={}",
                key, partition, offset, traceId, event);

        // Simulate a non-retryable validation error to demo the DLT path.
        if (event.getQuantity() != null && event.getQuantity() <= 0) {
            throw new IllegalArgumentException("quantity must be > 0 for order " + event.getOrderId());
        }

        // Simulate a transient failure for one specific test status to demo
        // the retry-then-DLT path with the exponential backoff handler.
        if (event.getStatus() == OrderStatus.CANCELLED
                && event.getCustomerId() != null
                && event.getCustomerId().endsWith("-fail")) {
            throw new IllegalStateException("transient downstream failure for " + event.getOrderId());
        }

        processOrder(event);

        // Acknowledge only after successful processing => at-least-once delivery.
        ack.acknowledge();
    }

    private void processOrder(OrderEvent event) {
        // Your real work would call services / DB writes / outbound APIs ...
        log.debug("Processed order {} status={}", event.getOrderId(), event.getStatus());
    }
}
