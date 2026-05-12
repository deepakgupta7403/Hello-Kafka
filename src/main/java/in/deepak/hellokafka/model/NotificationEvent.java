package in.deepak.hellokafka.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class NotificationEvent {

    private String notificationId;
    private String recipient;
    private String channel;     // EMAIL, SMS, PUSH
    private String message;
    /** "high" notifications are processed; others are filtered out. */
    private String priority;
    private Instant occurredAt;
}
