package com.john_robert.payment_service.repository;

import com.john_robert.payment_service.domain.Payment;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

import java.util.Optional;

@Repository
public interface PaymentRepository extends JpaRepository<Payment, String> {
    boolean existsByOrderId(String orderId);

    Optional<Payment> findByOrderId(String s);
}
