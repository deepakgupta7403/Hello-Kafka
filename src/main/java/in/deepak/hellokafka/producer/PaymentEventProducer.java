package in.deepak.hellokafka.producer;

import in.deepak.hellokafka.model.PaymentEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Component
@RequiredArgsConstructor
public class PaymentEventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topics.payments}")
    private String paymentsTopic;

    public CompletableFuture<SendResult<String, Object>> publish(PaymentEvent event) {
        // Keying on orderId keeps all payment attempts for the same order on
        // a single partition (same ordering guarantee).
        return kafkaTemplate.send(paymentsTopic, event.getOrderId(), event)
                .whenComplete((r, ex) -> {
                    if (ex != null) {
                        log.error("Payment publish failed paymentId={}", event.getPaymentId(), ex);
                    } else {
                        log.info("Payment paymentId={} -> partition={} offset={}",
                                event.getPaymentId(),
                                r.getRecordMetadata().partition(),
                                r.getRecordMetadata().offset());
                    }
                });
    }
}
