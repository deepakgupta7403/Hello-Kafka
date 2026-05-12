package in.deepak.hellokafka.config;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Primary;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.kafka.transaction.KafkaTransactionManager;

import java.util.HashMap;
import java.util.Map;

/**
 * Two producer flavours:
 *
 *  1. The <b>default, idempotent</b> producer / template — used everywhere
 *     in the app for normal "fire-and-trace" sends. Idempotence dedupes
 *     retries at the broker, so retried sends don't create duplicates.
 *
 *  2. A <b>transactional</b> producer / template — required when you want
 *     to atomically publish multiple records (and optionally commit consumer
 *     offsets in the same transaction). This enables exactly-once semantics
 *     end-to-end together with {@code isolation.level=read_committed} on the
 *     consumer side.
 */
@Configuration
@RequiredArgsConstructor
public class KafkaProducerConfig {

    private final AppKafkaProperties props;

    /* ----------------------------- defaults ----------------------------- */

    private Map<String, Object> baseProducerProps() {
        Map<String, Object> cfg = new HashMap<>();
        cfg.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, props.getBootstrapServers());
        cfg.put(ProducerConfig.CLIENT_ID_CONFIG, props.getClientId() + "-producer");
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
        cfg.put(ProducerConfig.ACKS_CONFIG, "all");
        cfg.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
        cfg.put(ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 5);
        cfg.put(ProducerConfig.RETRIES_CONFIG, 10);
        cfg.put(ProducerConfig.LINGER_MS_CONFIG, 20);
        cfg.put(ProducerConfig.BATCH_SIZE_CONFIG, 32 * 1024);
        cfg.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "lz4");
        cfg.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 120_000);
        cfg.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30_000);
        // Emit Spring's __TypeId__ header so non-Spring consumers can route.
        cfg.put(JacksonJsonSerializer.ADD_TYPE_INFO_HEADERS, true);
        return cfg;
    }

    /* --------------------------- default factory ------------------------- */

    @Bean
    @Primary
    public ProducerFactory<String, Object> producerFactory() {
        return new DefaultKafkaProducerFactory<>(baseProducerProps());
    }

    @Bean
    @Primary
    public KafkaTemplate<String, Object> kafkaTemplate(
            @Qualifier("producerFactory") ProducerFactory<String, Object> pf) {
        KafkaTemplate<String, Object> tpl = new KafkaTemplate<>(pf);
        // Capture observability metadata on every send (latency, errors, ...).
        tpl.setObservationEnabled(true);
        return tpl;
    }

    /* -------------------------- transactional --------------------------- */

    @Bean
    public ProducerFactory<String, Object> transactionalProducerFactory() {
        DefaultKafkaProducerFactory<String, Object> factory =
                new DefaultKafkaProducerFactory<>(baseProducerProps());
        // The prefix must be stable per *instance*. With multiple replicas
        // append the pod / host name to make each producer's id unique.
        factory.setTransactionIdPrefix(props.getTransactionIdPrefix());
        return factory;
    }

    @Bean
    public KafkaTemplate<String, Object> transactionalKafkaTemplate(
            @Qualifier("transactionalProducerFactory") ProducerFactory<String, Object> tpf) {
        return new KafkaTemplate<>(tpf);
    }

    @Bean
    public KafkaTransactionManager<String, Object> kafkaTransactionManager(
            @Qualifier("transactionalProducerFactory") ProducerFactory<String, Object> tpf) {
        return new KafkaTransactionManager<>(tpf);
    }
}
