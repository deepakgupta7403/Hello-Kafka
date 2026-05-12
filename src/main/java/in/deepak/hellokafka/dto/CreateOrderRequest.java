package in.deepak.hellokafka.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.math.BigDecimal;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class CreateOrderRequest {

    @NotBlank(message = "customerId is required")
    private String customerId;

    @NotBlank(message = "product is required")
    private String product;

    @NotNull
    @Positive(message = "quantity must be > 0")
    private Integer quantity;

    @NotNull
    @Positive(message = "amount must be > 0")
    private BigDecimal amount;
}
