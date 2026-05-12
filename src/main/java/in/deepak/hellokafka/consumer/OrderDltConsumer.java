package in.deepak.hellokafka.consumer;

import in.deepak.hellokafka.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * Reads the {@code orders.events.DLT} populated by
 * {@link org.springframework.kafka.listener.DeadLetterPublishingRecoverer}.
 * The standard headers added by the recoverer let you see <i>why</i> a record
 * was dead-lettered.
 *
 * In real systems this is where you'd persist the bad record + cause to a
 * database table for human triage, or fire an alert.
 */
@Slf4j
@Component
public class OrderDltConsumer {

    @KafkaListener(
            topics = "${app.kafka.topics.orders-dlt}",
            groupId = "hello-kafka-orders-dlt",
            containerFactory = "orderListenerContainerFactory")
    public void onDlt(
            OrderEvent event,
            @Header(name = KafkaHeaders.DLT_EXCEPTION_FQCN, required = false) String exceptionClass,
            @Header(name = KafkaHeaders.DLT_EXCEPTION_MESSAGE, required = false) String exceptionMessage,
            @Header(name = KafkaHeaders.DLT_ORIGINAL_TOPIC, required = false) String originalTopic,
            @Header(name = KafkaHeaders.DLT_ORIGINAL_OFFSET, required = false) Long originalOffset,
            Acknowledgment ack) {

        log.error("[orders.DLT] order={} origin={}#{} cause={} : {}",
                event.getOrderId(), originalTopic, originalOffset, exceptionClass, exceptionMessage);

        // TODO in real life: store in DB, raise alert, etc.
        ack.acknowledge();
    }
}
