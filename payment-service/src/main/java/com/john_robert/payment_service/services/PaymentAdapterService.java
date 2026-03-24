package com.john_robert.payment_service.services;

import org.springframework.stereotype.Service;

import java.math.BigDecimal;

@
@Service
public class PaymentAdapterService {
    // Take payment will go to external provider and fulfil the payment request. if an error happens then it would generate a payment exception

    public void takePayment(String customerId, String orderId, String paymentId, BigDecimal amount) throws PaymentException{
        // Simulate failure - if customerId starts with "fail", reject payment
    }
}
