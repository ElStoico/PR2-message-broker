package com.messagebroker.messagebroker.repository;

import java.util.List;
import java.util.Optional;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.stereotype.Repository;

import com.messagebroker.messagebroker.entity.PaymentProcessingStep;

@Repository
public interface PaymentProcessingStepRepository extends JpaRepository<PaymentProcessingStep, Long> {
    Optional<PaymentProcessingStep> findByOrderId(String orderId);
    boolean existsByOrderId(String orderId);

        @Query("""
                        SELECT p FROM PaymentProcessingStep p
                        WHERE p.stepCCompleted = true
                            AND (p.stepDCompleted = false OR p.stepDCompleted IS NULL)
                        """)
        List<PaymentProcessingStep> findReadyForShipping();
}
