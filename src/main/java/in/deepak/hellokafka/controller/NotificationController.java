package in.deepak.hellokafka.controller;

import in.deepak.hellokafka.dto.ApiResponse;
import in.deepak.hellokafka.dto.CreateNotificationRequest;
import in.deepak.hellokafka.model.NotificationEvent;
import in.deepak.hellokafka.producer.NotificationEventProducer;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.UUID;

@RestController
@RequestMapping("/api/notifications")
@RequiredArgsConstructor
@Tag(name = "Notifications", description = "Publish notification events (email, SMS, push, ...)")
public class NotificationController {

    private final NotificationEventProducer producer;

    @Operation(summary = "Send notification",
            description = "Publish a NotificationEvent to the notifications topic.")
    @PostMapping
    public ResponseEntity<ApiResponse<NotificationEvent>> send(@Valid @RequestBody CreateNotificationRequest req) {
        NotificationEvent event = NotificationEvent.builder()
                .notificationId(UUID.randomUUID().toString())
                .recipient(req.getRecipient())
                .channel(req.getChannel())
                .message(req.getMessage())
                .priority(req.getPriority())
                .occurredAt(Instant.now())
                .build();
        producer.publish(event);
        return ResponseEntity.accepted().body(ApiResponse.ok("notification accepted", event));
    }
}
