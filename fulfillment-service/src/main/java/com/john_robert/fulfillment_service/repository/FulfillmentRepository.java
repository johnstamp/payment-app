package com.john_robert.fulfillment_service.repository;

import com.john_robert.fulfillment_service.domain.Fulfillment;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Repository;

@Repository
public interface FulfillmentRepository  extends JpaRepository<Fulfillment, String> {
}
