package com.messagebroker.messagebroker.entity;

import java.time.LocalDateTime;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Entity
@Table(name = "payment_processing_steps")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class PaymentProcessingStep {
    
    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;
    
    @Column(nullable = false, unique = true)
    private String orderId;
    
    @Column
    private String usuarioId;
    
    @Column
    private Double totalAmount;
    
    @Column
    private Double accumulatedPaid;
    
    // Step tracking
    @Column
    private Boolean stepACompleted;
    
    @Column
    private LocalDateTime stepATimestamp;
    
    @Column
    private String stepANotes;
    
    @Column
    private Boolean stepBCompleted;
    
    @Column
    private LocalDateTime stepBTimestamp;
    
    @Column
    private String stepBNotes;
    
    @Column
    private Boolean stepCCompleted;
    
    @Column
    private LocalDateTime stepCTimestamp;
    
    @Column
    private String stepCNotes;
    
    @Column
    private Boolean stepDCompleted;
    
    @Column
    private LocalDateTime stepDTimestamp;
    
    @Column
    private String stepDNotes;
    
    // Overall status
    @Column(nullable = false)
    private String status;
    
    @Column(nullable = false, updatable = false)
    private LocalDateTime createdAt;
    
    @Column(nullable = false)
    private LocalDateTime updatedAt;
    
    @jakarta.persistence.PrePersist
    protected void onCreate() {
        createdAt = LocalDateTime.now();
        updatedAt = LocalDateTime.now();
        if (status == null) {
            status = "PENDING";
        }
    }
    
    @jakarta.persistence.PreUpdate
    protected void onUpdate() {
        updatedAt = LocalDateTime.now();
    }
}
