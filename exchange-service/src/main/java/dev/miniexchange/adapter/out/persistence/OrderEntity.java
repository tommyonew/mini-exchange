package dev.miniexchange.adapter.out.persistence;

import dev.miniexchange.domain.order.OrderStatus;
import dev.miniexchange.domain.order.Side;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import lombok.AccessLevel;
import lombok.Getter;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "orders")
@Getter
@NoArgsConstructor(access = AccessLevel.PROTECTED)
class OrderEntity {

    @Id
    private long id;

    private long accountId;

    private String clientOrderId;

    private String symbol;

    @Enumerated(EnumType.STRING)
    private Side side;

    private long limitPrice;

    private long quantity;

    private long filledQuantity;

    @Enumerated(EnumType.STRING)
    private OrderStatus status;

    private Instant acceptedAt;

    private Instant processedAt;
}
