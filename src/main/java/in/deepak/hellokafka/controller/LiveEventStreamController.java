package in.deepak.hellokafka.controller;

import in.deepak.hellokafka.config.AppKafkaProperties;
import io.swagger.v3.oas.annotations.Hidden;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;

/**
 * Streams every record produced to the app's Kafka topics to all connected
 * browsers via Server-Sent Events. Powers the "Live Lab" page so users can see
 * messages land in the correct partition as soon as they hit "Send".
 *
 * <p>This is a passive tap — it does not interfere with the real business
 * consumers. It runs in its own consumer group ({@code ui-live-tap}) starting
 * from the latest offset.
 */
@Slf4j
@Hidden
@RestController
@RequestMapping("/api/live")
@RequiredArgsConstructor
public class LiveEventStreamController {

    private final CopyOnWriteArrayList<SseEmitter> emitters = new CopyOnWriteArrayList<>();

    @GetMapping(path = "/events", produces = "text/event-stream")
    public SseEmitter events() {
        SseEmitter emitter = new SseEmitter(0L); // never time out from the server side
        emitters.add(emitter);
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(() -> emitters.remove(emitter));
        emitter.onError(e -> emitters.remove(emitter));
        try {
            emitter.send(SseEmitter.event().name("hello").data("{\"connected\":true}").build());
        } catch (IOException e) {
            emitters.remove(emitter);
        }
        log.debug("Live SSE client connected. Active clients: {}", emitters.size());
        return emitter;
    }

    @KafkaListener(
            topics = {"orders.events", "orders.events.DLT", "payments.events", "notifications.events"},
            groupId = "ui-live-tap",
            containerFactory = "liveTapListenerContainerFactory"
    )
    public void tap(
            @Payload(required = false) String value,
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(value = KafkaHeaders.RECEIVED_KEY, required = false) String key,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset,
            @Header(KafkaHeaders.RECEIVED_TIMESTAMP) long timestamp
    ) {
        // Value bytes are already JSON (the producers use JsonSerializer), so we
        // can splice them straight into the payload without re-serialising.
        String json = "{"
                + "\"topic\":\"" + topic + "\","
                + "\"partition\":" + partition + ","
                + "\"offset\":" + offset + ","
                + "\"key\":" + (key == null ? "null" : "\"" + escape(key) + "\"") + ","
                + "\"timestamp\":" + timestamp + ","
                + "\"value\":" + (value == null || value.isBlank() ? "null" : value)
                + "}";
        broadcast(json);
    }

    private void broadcast(String data) {
        for (SseEmitter em : emitters) {
            try {
                em.send(SseEmitter.event().name("kafka").data(data).build());
            } catch (Exception ex) {
                emitters.remove(em);
            }
        }
    }

    private static String escape(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"");
    }

    /**
     * Plain String/String consumer factory for the UI tap. Reading the value
     * as a raw String avoids deserialising into a model type — we just need
     * the JSON text to forward to the browser.
     */
    @Configuration
    static class LiveTapConfig {

        private final AppKafkaProperties props;

        LiveTapConfig(AppKafkaProperties props) {
            this.props = props;
        }

        @Bean
        public ConsumerFactory<String, String> liveTapConsumerFactory() {
            Map<String, Object> cfg = new HashMap<>();
            cfg.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, props.getBootstrapServers());
            cfg.put(ConsumerConfig.CLIENT_ID_CONFIG, props.getClientId() + "-ui-tap");
            cfg.put(ConsumerConfig.GROUP_ID_CONFIG, "ui-live-tap");
            cfg.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "latest");
            cfg.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);
            cfg.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
            cfg.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            cfg.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
            return new DefaultKafkaConsumerFactory<>(cfg);
        }

        @Bean
        public ConcurrentKafkaListenerContainerFactory<String, String> liveTapListenerContainerFactory(
                @Qualifier("liveTapConsumerFactory") ConsumerFactory<String, String> factory) {
            ConcurrentKafkaListenerContainerFactory<String, String> f =
                    new ConcurrentKafkaListenerContainerFactory<>();
            f.setConsumerFactory(factory);
            f.setConcurrency(1);
            return f;
        }
    }
}
