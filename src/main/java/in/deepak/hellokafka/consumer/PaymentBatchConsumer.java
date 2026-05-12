package in.deepak.hellokafka.consumer;

import in.deepak.hellokafka.model.PaymentEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * Batch consumer. Each poll hands the listener a {@code List<...>} of records.
 *
 * Use batch mode when downstream work is itself batch-friendly: bulk DB
 * inserts, payment reconciliation, ETL, ... It dramatically reduces per-record
 * overhead at the cost of higher per-poll latency.
 */
@Slf4j
@Component
public class PaymentBatchConsumer {

    @KafkaListener(
            topics = "${app.kafka.topics.payments}",
            groupId = "hello-kafka-payments",
            containerFactory = "batchKafkaListenerContainerFactory")
    public void onPaymentBatch(List<ConsumerRecord<String, PaymentEvent>> batch, Acknowledgment ack) {
        log.info("[payments] received batch of {} records", batch.size());

        // Pretend we're bulk-inserting these into a database / reconciling.
        for (ConsumerRecord<String, PaymentEvent> rec : batch) {
            PaymentEvent evt = rec.value();
            log.debug("[payments] partition={} offset={} payment={} success={}",
                    rec.partition(), rec.offset(), evt.getPaymentId(), evt.isSuccess());
        }

        // Ack the WHOLE batch atomically — either we processed all of them
        // or we replay all of them on next restart (at-least-once on a batch).
        ack.acknowledge();
    }
}
