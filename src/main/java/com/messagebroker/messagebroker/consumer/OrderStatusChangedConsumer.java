package com.messagebroker.messagebroker.consumer;

import com.messagebroker.messagebroker.dto.OrderStatusChangedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Component;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderStatusChangedConsumer {

    private final JavaMailSender mailSender;

    @Value("${app.mail.from}")
    private String mailFrom;

    @Value("${app.mail.to}")
    private String mailTo;

    @KafkaListener(topics = "${topic.order-status-changed}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(String payload) throws Exception {
        log.info("[CONSUMER-STATUS] ===== START: Received order status changed message =====");
        log.info("[CONSUMER-STATUS] Raw payload: {}", payload);
        
        try {
            // Parse the JSON payload manually since we receive it as String
            OrderStatusChangedEvent event = parseOrderStatusEvent(payload);
            log.info("[CONSUMER-STATUS] Parsed event: {}", event);
            
            if (event.getOrderId() == null || event.getNewStatus() == null) {
                log.warn("[CONSUMER-STATUS] ⚠ Invalid event: orderId or status is null");
                return;
            }

            log.info("[CONSUMER-STATUS] Processing: orderId={}, status: {} -> {}", 
                    event.getOrderId(), event.getPreviousStatus(), event.getNewStatus());
            
            // Send email notification
            sendStatusNotificationEmail(event);
            
            log.info("[CONSUMER-STATUS] ✓ Order status notification sent - orderId={} newStatus={}", 
                    event.getOrderId(), event.getNewStatus());
            log.info("[CONSUMER-STATUS] ===== END: Message processed successfully =====");
            
        } catch (Exception e) {
            log.error("[CONSUMER-STATUS] ✗ Error processing order status message: {}", e.getMessage(), e);
            throw e;
        }
    }

    private OrderStatusChangedEvent parseOrderStatusEvent(String json) {
        // Simple JSON parsing using string manipulation
        // In production, use ObjectMapper
        OrderStatusChangedEvent event = new OrderStatusChangedEvent();
        
        // Extract fields using regex or simple substring parsing
        event.setOrderId(extractJsonValue(json, "orderId"));
        event.setUsuarioId(extractJsonValue(json, "usuarioId"));
        event.setProductId(extractJsonValue(json, "productId"));
        event.setNewStatus(extractJsonValue(json, "newStatus"));
        event.setPreviousStatus(extractJsonValue(json, "previousStatus"));
        
        String priceStr = extractJsonValue(json, "totalPrice");
        if (priceStr != null && !priceStr.isEmpty()) {
            event.setTotalPrice(Double.parseDouble(priceStr));
        }
        
        String timestampStr = extractJsonValue(json, "timestamp");
        if (timestampStr != null && !timestampStr.isEmpty()) {
            event.setTimestamp(Long.parseLong(timestampStr));
        }
        
        return event;
    }

    private String extractJsonValue(String json, String key) {
        String searchKey = "\"" + key + "\":";
        int startIndex = json.indexOf(searchKey);
        
        if (startIndex == -1) {
            return null;
        }
        
        startIndex += searchKey.length();
        
        // Skip whitespace
        while (startIndex < json.length() && Character.isWhitespace(json.charAt(startIndex))) {
            startIndex++;
        }
        
        if (startIndex >= json.length()) {
            return null;
        }
        
        // Handle string values (quoted)
        if (json.charAt(startIndex) == '"') {
            startIndex++;
            int endIndex = json.indexOf('"', startIndex);
            if (endIndex != -1) {
                return json.substring(startIndex, endIndex);
            }
        } else {
            // Handle numeric values
            int endIndex = startIndex;
            while (endIndex < json.length() && 
                   (Character.isDigit(json.charAt(endIndex)) || json.charAt(endIndex) == '.')) {
                endIndex++;
            }
            if (endIndex > startIndex) {
                return json.substring(startIndex, endIndex);
            }
        }
        
        return null;
    }

    private void sendStatusNotificationEmail(OrderStatusChangedEvent event) {
        try {
            SimpleMailMessage message = new SimpleMailMessage();
            message.setFrom(mailFrom);
            message.setTo(mailTo);
            message.setSubject("Actualización de Estado de Orden - " + event.getOrderId());
            
            String body = String.format(
                    "Su orden %s ha cambiado de estado.\n\n" +
                    "Estado anterior: %s\n" +
                    "Estado nuevo: %s\n" +
                    "Precio total: $%.2f\n" +
                    "ID de usuario: %s\n" +
                    "ID de producto: %s\n" +
                    "Timestamp: %d\n\n" +
                    "Gracias por su compra.",
                    event.getOrderId(),
                    event.getPreviousStatus(),
                    event.getNewStatus(),
                    event.getTotalPrice(),
                    event.getUsuarioId(),
                    event.getProductId(),
                    event.getTimestamp()
            );
            
            message.setText(body);
            
            log.debug("[CONSUMER-STATUS] Sending email to: {} with subject: {}", mailTo, message.getSubject());
            mailSender.send(message);
            log.info("[CONSUMER-STATUS] Email sent successfully");
            
        } catch (Exception e) {
            log.error("[CONSUMER-STATUS] Failed to send email notification: {}", e.getMessage(), e);
            // Don't re-throw - we still want to mark message as consumed even if email fails
        }
    }
}
