package in.deepak.hellokafka.consumer;

import in.deepak.hellokafka.model.NotificationEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.BackOff;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;

/**
 * Two features in one class:
 *
 *  1. <b>Filtering</b>: only "high" priority notifications are processed.
 *     We do it inline in the method body — Spring also supports a
 *     {@code RecordFilterStrategy} bound to the container factory if you
 *     prefer keeping listeners free of routing logic.
 *
 *  2. <b>@RetryableTopic</b>: Spring Kafka automatically provisions a chain
 *     of retry topics (e.g. {@code -retry-0}, {@code -retry-1}) and a DLT.
 *     A failing record is forwarded to the next retry topic with a backoff
 *     header, and finally to the DLT when the budget is spent. This is
 *     <i>non-blocking</i> retry — the main consumer doesn't pause.
 */
@Slf4j
@Component
public class NotificationConsumer {

    @RetryableTopic(
            attempts = "4",
            backOff = @BackOff(delay = 1000, multiplier = 2.0, maxDelay = 10_000),
            autoCreateTopics = "true",
            dltStrategy = DltStrategy.FAIL_ON_ERROR,
            include = { RuntimeException.class })
    @KafkaListener(
            topics = "${app.kafka.topics.notifications}",
            groupId = "hello-kafka-notifications",
            containerFactory = "notificationListenerContainerFactory")
    public void onNotification(
            NotificationEvent event,
            @Header(name = "priority", required = false) String priority) {

        // ---- inline filter ----
        if (!"high".equalsIgnoreCase(priority) && !"high".equalsIgnoreCase(event.getPriority())) {
            log.debug("[notifications] dropping non-high priority notification id={}",
                    event.getNotificationId());
            return;
        }

        log.info("[notifications] sending {} to {} via {}",
                event.getMessage(), event.getRecipient(), event.getChannel());

        // Simulate intermittent failure -> @RetryableTopic kicks in.
        if (event.getMessage() != null && event.getMessage().toLowerCase().contains("boom")) {
            throw new RuntimeException("simulated send failure for " + event.getNotificationId());
        }
    }

    /**
     * Handler for messages that exhausted all retries. Inspect them here,
     * page someone, or write them to a database for manual triage.
     */
    @DltHandler
    public void onDlt(NotificationEvent event,
                      @Header(KafkaHeaders.ORIGINAL_TOPIC) String originalTopic,
                      @Header(KafkaHeaders.EXCEPTION_MESSAGE) String exMsg) {
        log.error("[notifications.DLT] origin={} id={} cause={}",
                originalTopic, event.getNotificationId(), exMsg);
    }
}
