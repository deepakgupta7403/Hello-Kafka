package in.deepak.hellokafka.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Pattern;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class CreateNotificationRequest {

    @NotBlank
    private String recipient;

    @NotBlank
    @Pattern(regexp = "EMAIL|SMS|PUSH", message = "channel must be EMAIL, SMS or PUSH")
    private String channel;

    @NotBlank
    private String message;

    /** "high" notifications pass the filter; others are dropped by the consumer. */
    @Pattern(regexp = "high|normal|low", message = "priority must be high, normal or low")
    private String priority;
}
