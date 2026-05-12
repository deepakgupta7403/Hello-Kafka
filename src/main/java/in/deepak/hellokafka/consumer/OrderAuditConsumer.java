package in.deepak.hellokafka.consumer;

import in.deepak.hellokafka.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

/**
 * Second consumer of the same {@code orders.events} topic, in a <i>different</i>
 * consumer group. Demonstrates fan-out: every record is delivered to every
 * group independently, so this consumer sees everything the main consumer sees
 * but can do its own thing (auditing, analytics, mirroring to a warehouse...).
 */
@Slf4j
@Component
public class OrderAuditConsumer {

    @KafkaListener(
            topics = "${app.kafka.topics.orders}",
            groupId = "hello-kafka-orders-audit",
            containerFactory = "orderListenerContainerFactory")
    public void audit(OrderEvent event, Acknowledgment ack) {
        log.info("[audit] order={} status={} amount={}",
                event.getOrderId(), event.getStatus(), event.getAmount());
        ack.acknowledge();
    }
}
