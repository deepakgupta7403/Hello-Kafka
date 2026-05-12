package in.deepak.hellokafka.config;

import lombok.RequiredArgsConstructor;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

import java.util.Map;

/**
 * Topic creation via the AdminClient.
 *
 * Spring picks up every {@link NewTopic} bean and asks the broker to create
 * (or align) the topic on startup — gives you idempotent, code-as-config
 * topic management instead of relying on auto-creation (which is fragile and
 * disabled in most production clusters).
 *
 * Partition / replica numbers below are local-dev defaults. In a real cluster
 * bump partitions to your expected parallelism and set replication to 3.
 */
@Configuration
@RequiredArgsConstructor
public class KafkaTopicConfig {

    private final AppKafkaProperties props;

    /** AdminClient used by Spring to align topics at startup. */
    @Bean
    public KafkaAdmin kafkaAdmin() {
        KafkaAdmin admin = new KafkaAdmin(Map.of(
                AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, props.getBootstrapServers(),
                AdminClientConfig.CLIENT_ID_CONFIG, props.getClientId() + "-admin"));
        admin.setFatalIfBrokerNotAvailable(false);
        return admin;
    }

    @Bean
    public NewTopic ordersTopic() {
        return TopicBuilder.name(props.getTopics().getOrders())
                .partitions(3)
                .replicas(1)
                .config("retention.ms", String.valueOf(7L * 24 * 60 * 60 * 1000))   // 7 days
                .config("min.insync.replicas", "1")
                .build();
    }

    @Bean
    public NewTopic ordersDltTopic() {
        return TopicBuilder.name(props.getTopics().getOrdersDlt())
                .partitions(3)
                .replicas(1)
                .config("retention.ms", String.valueOf(30L * 24 * 60 * 60 * 1000))  // 30 days
                .build();
    }

    @Bean
    public NewTopic paymentsTopic() {
        return TopicBuilder.name(props.getTopics().getPayments())
                .partitions(6)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic notificationsTopic() {
        return TopicBuilder.name(props.getTopics().getNotifications())
                .partitions(3)
                .replicas(1)
                .build();
    }
}
