package com.john_robert.payment_app.domain;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.util.UUID;

@Entity
@Table(name = "orders")
@Getter
@Setter
@NoArgsConstructor
public class Order {
    @Id
    private UUID orderId;
    private String customerId;
    @Enumerated(EnumType.STRING)
    private OrderStatus status;

}
