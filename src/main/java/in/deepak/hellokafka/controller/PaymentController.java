package in.deepak.hellokafka.controller;

import in.deepak.hellokafka.dto.ApiResponse;
import in.deepak.hellokafka.dto.CreatePaymentRequest;
import in.deepak.hellokafka.model.PaymentEvent;
import in.deepak.hellokafka.producer.PaymentEventProducer;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import lombok.RequiredArgsConstructor;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

@RestController
@RequestMapping("/api/payments")
@RequiredArgsConstructor
@Tag(name = "Payments", description = "Publish payment events; also exercises the batch listener")
public class PaymentController {

    private final PaymentEventProducer producer;

    @Operation(summary = "Submit payment",
            description = "Publish a single PaymentEvent to the payments topic.")
    @PostMapping
    public ResponseEntity<ApiResponse<PaymentEvent>> pay(@Valid @RequestBody CreatePaymentRequest req) {
        PaymentEvent event = PaymentEvent.builder()
                .paymentId(UUID.randomUUID().toString())
                .orderId(req.getOrderId())
                .amount(req.getAmount())
                .method(req.getMethod())
                .success(req.isSuccess())
                .occurredAt(Instant.now())
                .build();
        producer.publish(event);
        return ResponseEntity.accepted().body(ApiResponse.ok("payment accepted", event));
    }

    @Operation(summary = "Load test (batch listener)",
            description = "Fire `count` synthetic payments for a single orderId to exercise "
                    + "the batch listener. Watch the logs for \"received batch of N records\".")
    @PostMapping("/load")
    public ResponseEntity<ApiResponse<Integer>> load(
            @RequestParam @Min(1) int count,
            @RequestParam(defaultValue = "ORDER-LOAD") String orderId) {
        List<PaymentEvent> events = new ArrayList<>(count);
        for (int i = 0; i < count; i++) {
            PaymentEvent e = PaymentEvent.builder()
                    .paymentId(UUID.randomUUID().toString())
                    .orderId(orderId)
                    .amount(java.math.BigDecimal.valueOf(100 + i))
                    .method("CARD")
                    .success(true)
                    .occurredAt(Instant.now())
                    .build();
            events.add(e);
            producer.publish(e);
        }
        return ResponseEntity.accepted().body(ApiResponse.ok("published", count));
    }
}
