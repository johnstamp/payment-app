package com.john_robert.fulfillment_service.domain;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Entity
@Table(name = "fulfillments")
@Getter
@Setter
@NoArgsConstructor
public class Fulfillment {

    @Id
    private String id;
    private String orderId;
    private String paymentId;
    private String status;
}
