package com.messagebroker.messagebroker.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class OrderShippedEvent {
    private String orderId;
    private String usuarioId;
    private String status;
    private Long shippedAt;
}
