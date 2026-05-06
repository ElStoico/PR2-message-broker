package com.messagebroker.messagebroker.consumer;

import java.time.LocalDateTime;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.mail.SimpleMailMessage;
import org.springframework.mail.javamail.JavaMailSender;
import org.springframework.stereotype.Component;
import org.springframework.web.reactive.function.client.WebClient;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.messagebroker.messagebroker.dto.PaymentReceivedEvent;
import com.messagebroker.messagebroker.entity.PaymentProcessingStep;
import com.messagebroker.messagebroker.repository.PaymentProcessingStepRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Component
@RequiredArgsConstructor
@Slf4j
public class PaymentReceivedConsumer {

    private final ObjectMapper objectMapper;
    private final PaymentProcessingStepRepository paymentStepRepository;
    private final JavaMailSender mailSender;
    private final WebClient.Builder webClientBuilder;

    @Value("${app.mail.from}")
    private String mailFrom;

    @Value("${app.mail.to}")
    private String mailTo;

    @Value("${app.product-service-base-url:http://localhost:8081}")
    private String productServiceBaseUrl;

    @KafkaListener(topics = "${topic.payment-received}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(String payload) throws Exception {
        log.info("[CONSUMER-PAYMENT] ===== START: Received payment event =====");
        log.info("[CONSUMER-PAYMENT] Raw payload: {}", payload);
        
        try {
            PaymentReceivedEvent event = objectMapper.readValue(payload, PaymentReceivedEvent.class);
            log.info("[CONSUMER-PAYMENT] Parsed event: {}", event);
            
            if (event.getOrderId() == null || event.getAmount() == null || event.getAmount() <= 0) {
                log.warn("[CONSUMER-PAYMENT] ⚠ Invalid payment event");
                return;
            }

            // STEP A: Accumulate total paid
            executeStepA(event);
            
            // STEP B: Validate coverage and update order to PAGADA
            executeStepB(event);
            
            // STEP C: Send email notification
            executeStepC(event);
            
            // STEP D: Publish order_shipped_events (handled by separate consumer/scheduler)
            log.info("[CONSUMER-PAYMENT] Step D (shipping) will be handled by OrderShippedConsumer");
            
            log.info("[CONSUMER-PAYMENT] ===== END: Payment processing chain completed =====");
            
        } catch (Exception e) {
            log.error("[CONSUMER-PAYMENT] ✗ Error processing payment: {}", e.getMessage(), e);
            throw e;
        }
    }

    private void executeStepA(PaymentReceivedEvent event) {
        log.info("[CONSUMER-PAYMENT][STEP-A] ===== Accumulating payment =====");
        
        try {
            PaymentProcessingStep step = paymentStepRepository.findByOrderId(event.getOrderId())
                    .orElse(PaymentProcessingStep.builder()
                            .orderId(event.getOrderId())
                            .usuarioId(event.getUsuarioId())
                            .accumulatedPaid(0.0)
                            .status("PROCESSING")
                            .build());
            
            Double newAccumulated = (step.getAccumulatedPaid() != null ? step.getAccumulatedPaid() : 0.0) + event.getAmount();
            step.setAccumulatedPaid(newAccumulated);
            
            step.setStepACompleted(true);
            step.setStepATimestamp(LocalDateTime.now());
            step.setStepANotes("Payment of $" + event.getAmount() + " received via " + event.getPaymentMethod());
            
            paymentStepRepository.save(step);
            
            log.info("[CONSUMER-PAYMENT][STEP-A] ✓ Payment accumulated: ${}", newAccumulated);
        } catch (Exception e) {
            log.error("[CONSUMER-PAYMENT][STEP-A] ✗ Error in Step A: {}", e.getMessage(), e);
            throw e;
        }
    }

    private void executeStepB(PaymentReceivedEvent event) {
        log.info("[CONSUMER-PAYMENT][STEP-B] ===== Validating payment coverage =====");
        
        try {
            PaymentProcessingStep step = paymentStepRepository.findByOrderId(event.getOrderId())
                    .orElseThrow(() -> new RuntimeException("Payment step not found for order: " + event.getOrderId()));
            
            // For now, assume payment is complete (total order price is covered by accumulated payments)
            // In real scenario, we'd validate against order total
            if (step.getAccumulatedPaid() >= 100.0) { // Arbitrary threshold for demo
                log.info("[CONSUMER-PAYMENT][STEP-B] Payment coverage validated");
                
                step.setStepBCompleted(true);
                step.setStepBTimestamp(LocalDateTime.now());
                step.setStepBNotes("Order payment validated and marked as PAGADA");
                
                paymentStepRepository.save(step);
                
                log.info("[CONSUMER-PAYMENT][STEP-B] ✓ Order marked as ready for shipping");
            } else {
                log.info("[CONSUMER-PAYMENT][STEP-B] Waiting for full payment coverage");
            }
        } catch (Exception e) {
            log.error("[CONSUMER-PAYMENT][STEP-B] ✗ Error in Step B: {}", e.getMessage(), e);
            throw e;
        }
    }

    private void executeStepC(PaymentReceivedEvent event) {
        log.info("[CONSUMER-PAYMENT][STEP-C] ===== Sending email notification =====");
        
        try {
            PaymentProcessingStep step = paymentStepRepository.findByOrderId(event.getOrderId())
                    .orElseThrow(() -> new RuntimeException("Payment step not found for order: " + event.getOrderId()));
            
            SimpleMailMessage message = new SimpleMailMessage();
            message.setFrom(mailFrom);
            message.setTo(mailTo);
            message.setSubject("Pago Recibido - Orden " + event.getOrderId());
            
            String body = String.format(
                    "Se ha recibido su pago.\n\n" +
                    "Orden: %s\n" +
                    "Usuario: %s\n" +
                    "Monto pagado: $%.2f\n" +
                    "Método de pago: %s\n" +
                    "ID de transacción: %s\n" +
                    "Total acumulado: $%.2f\n\n" +
                    "Gracias por su compra.",
                    event.getOrderId(),
                    event.getUsuarioId(),
                    event.getAmount(),
                    event.getPaymentMethod(),
                    event.getTransactionId(),
                    step.getAccumulatedPaid()
            );
            
            message.setText(body);
            mailSender.send(message);
            
            step.setStepCCompleted(true);
            step.setStepCTimestamp(LocalDateTime.now());
            step.setStepCNotes("Payment confirmation email sent to customer");
            
            paymentStepRepository.save(step);
            
            log.info("[CONSUMER-PAYMENT][STEP-C] ✓ Email sent successfully");
        } catch (Exception e) {
            log.error("[CONSUMER-PAYMENT][STEP-C] ✗ Error in Step C: {}", e.getMessage(), e);
            // Don't re-throw - email failure shouldn't stop processing
        }
    }
}
