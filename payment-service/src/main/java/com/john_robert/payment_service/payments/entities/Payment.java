package com.john_robert.payment_service.payments.entities;

import jakarta.persistence.*;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.math.BigDecimal;

@Entity
@Table(name = "payments", uniqueConstraints = {
        @UniqueConstraint(columnNames = "orderId")
})
@Getter
@Setter
@NoArgsConstructor
public class Payment {
    @Id
    private String id;
    private String customerId;
    @Column(unique = true, nullable = false)
    private String orderId;
    private String status;
    private BigDecimal amount;
}
