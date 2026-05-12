package in.deepak.hellokafka.config;

import in.deepak.hellokafka.model.NotificationEvent;
import in.deepak.hellokafka.model.OrderEvent;
import in.deepak.hellokafka.model.PaymentEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Consumer factories + container factories + error handling.
 *
 * One container factory per use-case:
 *  - {@code orderListenerContainerFactory}        — single record, manual ack
 *  - {@code batchKafkaListenerContainerFactory}   — batch listener, manual ack
 *  - {@code notificationListenerContainerFactory} — RECORD ack, plays well with @RetryableTopic
 *
 * Naming each factory explicitly avoids a "primary factory" trap where one
 * listener accidentally picks up a factory typed for a different event class.
 */
@Slf4j
@Configuration
@RequiredArgsConstructor
public class KafkaConsumerConfig {

    private final AppKafkaProperties props;

    /* --------------------------- generic helpers ------------------------- */

    private <V> Map<String, Object> consumerProps(String groupId, Class<V> targetType) {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, props.getBootstrapServers());
        cfg.put(ConsumerConfig.CLIENT_ID_CONFIG, props.getClientId() + "-" + groupId);
        cfg.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        cfg.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        cfg.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        cfg.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 50);
        cfg.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 30_000);
        cfg.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 10_000);
        // Read only committed records — pairs with transactional producer.
        cfg.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        cfg.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        // ErrorHandlingDeserializer wraps the real deserializer so a poison
        // pill becomes a DeserializationException (handled by the error
        // handler) instead of killing the consumer thread.
        cfg.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);
        cfg.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JacksonJsonDeserializer.class);
        cfg.put(JacksonJsonDeserializer.TRUSTED_PACKAGES, "in.deepak.hellokafka.model");
        cfg.put(JacksonJsonDeserializer.VALUE_DEFAULT_TYPE, targetType.getName());
        // We bind types via @KafkaListener method signature, so ignore the
        // producer's __TypeId__ headers (decouples consumer from producer).
        cfg.put(JacksonJsonDeserializer.USE_TYPE_INFO_HEADERS, false);
        return cfg;
    }

    /* ----------------------- consumer factories ------------------------- */

    @Bean
    public ConsumerFactory<String, OrderEvent> orderConsumerFactory() {
        return new DefaultKafkaConsumerFactory<>(consumerProps("hello-kafka-orders", OrderEvent.class));
    }

    @Bean
    public ConsumerFactory<String, PaymentEvent> paymentConsumerFactory() {
        Map<String, Object> cfg = consumerProps("hello-kafka-payments", PaymentEvent.class);
        // Pull bigger windows so each poll returns a real batch.
        cfg.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 200);
        cfg.put(ConsumerConfig.FETCH_MIN_BYTES_CONFIG, 1024);
        cfg.put(ConsumerConfig.FETCH_MAX_WAIT_MS_CONFIG, 500);
        return new DefaultKafkaConsumerFactory<>(cfg);
    }

    @Bean
    public ConsumerFactory<String, NotificationEvent> notificationConsumerFactory() {
        return new DefaultKafkaConsumerFactory<>(
                consumerProps("hello-kafka-notifications", NotificationEvent.class));
    }

    /* ----------------------------- DLT recoverer ------------------------- */

    /**
     * Routes failed records to {@code <source-topic>.DLT}, preserving the
     * partition. Adds standard headers (exception class, message, stacktrace,
     * original topic/partition/offset/timestamp) so you can inspect what
     * went wrong without trawling server logs.
     */
    @Bean
    public DeadLetterPublishingRecoverer deadLetterPublishingRecoverer(
            KafkaTemplate<String, Object> kafkaTemplate) {
        return new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, ex) -> new TopicPartition(record.topic() + ".DLT", record.partition()));
    }

    /* ----------------------------- error handler ------------------------- */

    @Bean
    public DefaultErrorHandler defaultErrorHandler(DeadLetterPublishingRecoverer recoverer) {
        // 3 retries: ~1s, 2s, 4s — then dead-letter.
        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(1_000L);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(10_000L);

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        // These are pointless to retry — fail fast to the DLT.
        handler.addNotRetryableExceptions(
                IllegalArgumentException.class,
                org.springframework.kafka.support.serializer.DeserializationException.class);
        handler.setCommitRecovered(true);
        handler.setRetryListeners((rec, ex, attempt) ->
                log.warn("Retry #{} for record topic={} partition={} offset={} cause={}",
                        attempt, rec.topic(), rec.partition(), rec.offset(), ex.toString()));
        return handler;
    }

    /* ------------------------- container factories ----------------------- */

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderEvent> orderListenerContainerFactory(
            ConsumerFactory<String, OrderEvent> orderConsumerFactory,
            DefaultErrorHandler defaultErrorHandler) {

        ConcurrentKafkaListenerContainerFactory<String, OrderEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(orderConsumerFactory);
        factory.setConcurrency(3);
        factory.setCommonErrorHandler(defaultErrorHandler);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL_IMMEDIATE);
        factory.getContainerProperties().setObservationEnabled(true);
        return factory;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, PaymentEvent> batchKafkaListenerContainerFactory(
            ConsumerFactory<String, PaymentEvent> paymentConsumerFactory,
            DefaultErrorHandler defaultErrorHandler) {

        ConcurrentKafkaListenerContainerFactory<String, PaymentEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(paymentConsumerFactory);
        factory.setConcurrency(2);
        factory.setBatchListener(true);
        factory.setCommonErrorHandler(defaultErrorHandler);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        return factory;
    }

    /**
     * Used by the {@code @RetryableTopic} notification consumer.
     * RECORD ack mode auto-commits the offset after each successful invocation,
     * and after the framework forwards a failing record to the next retry
     * topic — so the user method doesn't need to fiddle with Acknowledgment.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> notificationListenerContainerFactory(
            ConsumerFactory<String, NotificationEvent> notificationConsumerFactory) {

        ConcurrentKafkaListenerContainerFactory<String, NotificationEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(notificationConsumerFactory);
        factory.setConcurrency(2);
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.RECORD);
        return factory;
    }
}
