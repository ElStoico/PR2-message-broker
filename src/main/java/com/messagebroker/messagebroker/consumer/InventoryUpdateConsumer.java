package com.messagebroker.messagebroker.consumer;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.messagebroker.messagebroker.dto.InventoryUpdateEvent;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;

@Component
@RequiredArgsConstructor
@Slf4j
public class InventoryUpdateConsumer {

    private final ObjectMapper objectMapper;
    private final WebClient.Builder webClientBuilder;

    @Value("${app.product-service-base-url:http://localhost:8081}")
    private String productServiceBaseUrl;

    @KafkaListener(topics = "${topic.inventory-update}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(String payload) throws Exception {
        log.info("[CONSUMER] ===== START: Received message from Kafka =====");
        log.info("[CONSUMER] Raw payload: {}", payload);
        
        InventoryUpdateEvent event;
        try {
            event = objectMapper.readValue(payload, InventoryUpdateEvent.class);
            log.info("[CONSUMER] Deserialized event: {}", event);
        } catch (Exception e) {
            log.error("[CONSUMER] ✗ Failed to deserialize message: {}", e.getMessage(), e);
            throw e;
        }
        
        if (event.getProductId() == null || event.getQuantity() == null || event.getQuantity() <= 0) {
            log.warn("[CONSUMER] ⚠ Ignorando evento de inventario invalido: {}", payload);
            return;
        }

        log.info("[CONSUMER] Processing: orderId={}, productId={}, quantity={}", 
                event.getOrderId(), event.getProductId(), event.getQuantity());
        
        int delta = -Math.abs(event.getQuantity());
        log.info("[CONSUMER] Calling productService PATCH /productos/{}/stock?delta={}", 
                event.getProductId(), delta);
        
        try {
            var response = webClientBuilder.baseUrl(productServiceBaseUrl)
                    .build()
                    .patch()
                    .uri(uriBuilder -> uriBuilder.path("/productos/{id}/stock")
                            .queryParam("delta", delta)
                            .build(event.getProductId()))
                    .retrieve()
                    .toBodilessEntity()
                    .block();
            
            log.info("[CONSUMER] ✓ Inventario actualizado exitosamente - orderId={} productId={} delta={}",
                    event.getOrderId(), event.getProductId(), delta);
        } catch (Exception e) {
            log.error("[CONSUMER] ✗ Error actualizando inventario: {}", e.getMessage(), e);
            throw e;
        }
        
        log.info("[CONSUMER] ===== END: Message processed successfully =====");
    }
}