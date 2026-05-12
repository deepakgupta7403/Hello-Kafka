package in.deepak.hellokafka.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

/**
 * App-owned Kafka configuration. Spring Boot 4 no longer auto-configures
 * Apache Kafka, so we hold all settings here and wire them into the
 * producer / consumer / admin beans ourselves.
 */
@Data
@ConfigurationProperties("app.kafka")
public class AppKafkaProperties {

    /** Comma-separated broker list — host1:9092,host2:9092 ... */
    private String bootstrapServers = "localhost:9092";

    private String clientId = "hello-kafka-app";

    /** Stable per-instance prefix for transactional producers. */
    private String transactionIdPrefix = "hello-kafka-tx-";

    private Topics topics = new Topics();

    @Data
    public static class Topics {
        private String orders = "orders.events";
        private String ordersDlt = "orders.events.DLT";
        private String payments = "payments.events";
        private String notifications = "notifications.events";
    }
}
