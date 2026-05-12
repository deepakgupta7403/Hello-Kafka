package in.deepak.hellokafka.producer;

import in.deepak.hellokafka.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * Publishes {@link OrderEvent}s.
 *
 * Key choice: <code>orderId</code> is the record key. Kafka guarantees order
 * <i>within</i> a partition, and records with the same key always land on the
 * same partition, so all events for a given order are processed in order even
 * with multiple consumer threads.
 */
@Slf4j
@Component
public class OrderEventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final KafkaTemplate<String, Object> txKafkaTemplate;

    @Value("${app.kafka.topics.orders}")
    private String ordersTopic;

    public OrderEventProducer(
            KafkaTemplate<String, Object> kafkaTemplate,
            @Qualifier("transactionalKafkaTemplate") KafkaTemplate<String, Object> txKafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.txKafkaTemplate = txKafkaTemplate;
    }

    /**
     * Fire a single order event. Returns the future so callers can wait for
     * the broker ack if they need to (most callers don't — fire and forget).
     */
    public CompletableFuture<SendResult<String, Object>> publish(OrderEvent event) {
        ProducerRecord<String, Object> record = new ProducerRecord<>(
                ordersTopic,
                null,                                // let Kafka pick partition from the key
                event.getOccurredAt() == null ? null : event.getOccurredAt().toEpochMilli(),
                event.getOrderId(),                  // KEY: same-order events stay ordered
                event);

        // Application-defined headers travel with the record — handy for
        // tracing, schema versioning, routing hints, ...
        record.headers().add(new RecordHeader("event-type", "OrderEvent".getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("schema-version", "1".getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("trace-id",
                UUID.randomUUID().toString().getBytes(StandardCharsets.UTF_8)));

        CompletableFuture<SendResult<String, Object>> future = kafkaTemplate.send(record);
        future.whenComplete((result, ex) -> {
            if (ex != null) {
                log.error("Failed to publish order={} cause={}", event.getOrderId(), ex.getMessage(), ex);
            } else {
                var meta = result.getRecordMetadata();
                log.info("Published order={} -> topic={} partition={} offset={}",
                        event.getOrderId(), meta.topic(), meta.partition(), meta.offset());
            }
        });
        return future;
    }

    /**
     * Publishes many events atomically. Either ALL are committed and become
     * visible to {@code read_committed} consumers, or NONE of them are.
     * Use this when you must avoid partial writes (e.g. when fanning out
     * derived events to multiple topics that must remain in sync).
     */
    public void publishAllInTransaction(List<OrderEvent> events) {
        txKafkaTemplate.executeInTransaction(tpl -> {
            for (OrderEvent event : events) {
                tpl.send(ordersTopic, event.getOrderId(), event);
            }
            log.info("Transactionally published {} order events", events.size());
            return null;
        });
    }
}
