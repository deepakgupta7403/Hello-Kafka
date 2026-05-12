package in.deepak.hellokafka.producer;

import in.deepak.hellokafka.model.NotificationEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.CompletableFuture;

@Slf4j
@Component
@RequiredArgsConstructor
public class NotificationEventProducer {

    private final KafkaTemplate<String, Object> kafkaTemplate;

    @Value("${app.kafka.topics.notifications}")
    private String notificationsTopic;

    public CompletableFuture<SendResult<String, Object>> publish(NotificationEvent event) {
        ProducerRecord<String, Object> record = new ProducerRecord<>(
                notificationsTopic,
                event.getRecipient(),       // KEY: ordering per recipient
                event);
        record.headers().add(new RecordHeader("priority",
                event.getPriority().getBytes(StandardCharsets.UTF_8)));
        return kafkaTemplate.send(record);
    }
}
