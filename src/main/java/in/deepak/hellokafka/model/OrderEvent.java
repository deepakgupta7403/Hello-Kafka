package in.deepak.hellokafka.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;
import java.time.Instant;

/**
 * Domain event for the order lifecycle. This is the payload that travels on
 * the {@code orders.events} topic. Keep event payloads small and stable —
 * downstream consumers depend on this shape.
 */
@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class OrderEvent {

    private String orderId;
    private String customerId;
    private String product;
    private Integer quantity;
    private BigDecimal amount;
    private OrderStatus status;
    private Instant occurredAt;
}