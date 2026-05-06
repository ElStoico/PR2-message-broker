package com.messagebroker.messagebroker.scheduler;

import java.time.LocalDateTime;
import java.util.List;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

import com.messagebroker.messagebroker.dto.OrderShippedEvent;
import com.messagebroker.messagebroker.entity.PaymentProcessingStep;
import com.messagebroker.messagebroker.repository.PaymentProcessingStepRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

@Component
@RequiredArgsConstructor
@Slf4j
public class OrderShippingScheduler {

    private final PaymentProcessingStepRepository paymentStepRepository;
    private final KafkaTemplate<String, OrderShippedEvent> kafkaTemplate;

    @Value("${topic.order-shipped}")
    private String orderShippedTopic;

    @Scheduled(
            fixedDelayString = "${app.scheduler.shipping.fixed-delay-ms:10000}",
            initialDelayString = "${app.scheduler.shipping.initial-delay-ms:10000}")
    public void processReadyOrdersForShipping() {
        List<PaymentProcessingStep> readyOrders = paymentStepRepository.findReadyForShipping();

        if (readyOrders.isEmpty()) {
            return;
        }

        log.info("[SCHEDULER-SHIPPING] Found {} order(s) ready for shipping", readyOrders.size());

        for (PaymentProcessingStep step : readyOrders) {
            try {
                OrderShippedEvent event = OrderShippedEvent.builder()
                        .orderId(step.getOrderId())
                        .usuarioId(step.getUsuarioId())
                        .status("SHIPPED")
                        .shippedAt(System.currentTimeMillis())
                        .build();

                kafkaTemplate.send(orderShippedTopic, step.getOrderId(), event)
                    .get(5, TimeUnit.SECONDS);

                step.setStepDCompleted(true);
                step.setStepDTimestamp(LocalDateTime.now());
                step.setStepDNotes("Order shipped event published to topic " + orderShippedTopic);
                step.setStatus("COMPLETED");

                paymentStepRepository.save(step);

                log.info("[SCHEDULER-SHIPPING] Published shipping event for orderId={}", step.getOrderId());
            } catch (Exception ex) {
                log.error("[SCHEDULER-SHIPPING] Failed processing orderId={}: {}", step.getOrderId(), ex.getMessage(), ex);
            }
        }
    }
}
