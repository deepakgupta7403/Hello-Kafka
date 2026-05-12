package in.deepak.hellokafka.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PaymentEvent {

    private String paymentId;
    private String orderId;
    private BigDecimal amount;
    private String method;          // CARD, UPI, NETBANKING ...
    private boolean success;
    private Instant occurredAt;
}