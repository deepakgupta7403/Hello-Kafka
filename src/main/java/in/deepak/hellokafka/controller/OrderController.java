package in.deepak.hellokafka.controller;

import in.deepak.hellokafka.dto.ApiResponse;
import in.deepak.hellokafka.dto.CreateOrderRequest;
import in.deepak.hellokafka.model.OrderEvent;
import in.deepak.hellokafka.service.OrderService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import lombok.RequiredArgsConstructor;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;

import java.util.List;

@RestController
@RequestMapping("/api/orders")
@RequiredArgsConstructor
@Validated
@Tag(name = "Orders", description = "Publish order lifecycle events to the orders topic")
public class OrderController {

    private final OrderService orderService;

    @Operation(summary = "Create order",
            description = "Create a single order and publish an OrderEvent.")
    @PostMapping
    public ResponseEntity<ApiResponse<OrderEvent>> create(@Valid @RequestBody CreateOrderRequest req) {
        OrderEvent event = orderService.createOrder(req);
        return ResponseEntity
                .status(HttpStatus.ACCEPTED)
                .body(ApiResponse.ok("order accepted", event));
    }

    @Operation(summary = "Cancel order",
            description = "Publish a cancellation event for an existing order id.")
    @PostMapping("/{orderId}/cancel")
    public ResponseEntity<ApiResponse<OrderEvent>> cancel(
            @PathVariable String orderId,
            @RequestParam String customerId) {
        OrderEvent event = orderService.cancelOrder(orderId, customerId);
        return ResponseEntity.accepted().body(ApiResponse.ok("cancel accepted", event));
    }

    @Operation(summary = "Bulk publish (transactional)",
            description = "Publish `count` orders atomically using a transactional producer. "
                    + "Either all become visible to read_committed consumers, or none.")
    @PostMapping("/bulk")
    public ResponseEntity<ApiResponse<List<OrderEvent>>> bulk(
            @RequestParam @Min(1) int count,
            @Valid @RequestBody CreateOrderRequest req) {
        List<OrderEvent> events = orderService.createBulkOrdersAtomically(req, count);
        return ResponseEntity
                .accepted()
                .body(ApiResponse.ok(events.size() + " orders published transactionally", events));
    }
}
