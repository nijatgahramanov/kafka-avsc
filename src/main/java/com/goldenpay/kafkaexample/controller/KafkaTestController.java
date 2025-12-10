package com.goldenpay.kafkaexample.controller;

import com.goldenpay.kafkaexample.model.NotificationEvent;
import com.goldenpay.kafkaexample.model.PaymentEvent;
import com.goldenpay.kafkaexample.producer.NotificationEventProducer;
import com.goldenpay.kafkaexample.producer.PaymentEventProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Slf4j
@RestController
@RequestMapping("/api/kafka")
@RequiredArgsConstructor
public class KafkaTestController {

    private final PaymentEventProducer paymentEventProducer;
    private final NotificationEventProducer notificationEventProducer;

    @PostMapping("/payment")
    public ResponseEntity<Map<String, String>> sendPaymentEvent(@RequestBody PaymentEvent event) {
        log.info("Received request to send payment event");

        if (event.getPaymentId() == null) {
            event.setPaymentId(UUID.randomUUID().toString());
        }
        if (event.getTimestamp() == null) {
            event.setTimestamp(LocalDateTime.now());
        }

        paymentEventProducer.sendPaymentEvent(event);

        Map<String, String> response = new HashMap<>();
        response.put("message", "Payment event sent successfully");
        response.put("paymentId", event.getPaymentId());

        return ResponseEntity.ok(response);
    }

    @PostMapping("/payment/sample")
    public ResponseEntity<Map<String, String>> sendSamplePaymentEvent() {
        log.info("Received request to send sample payment event");

        PaymentEvent event = PaymentEvent.builder()
                .paymentId(UUID.randomUUID().toString())
                .accountNumber("AZ12345678901234567890")
                .amount(new BigDecimal("150.50"))
                .currency("AZN")
                .status("PENDING")
                .description("Sample payment transaction")
                .timestamp(LocalDateTime.now())
                .transactionType("PAYMENT")
                .build();

        paymentEventProducer.sendPaymentEvent(event);

        Map<String, String> response = new HashMap<>();
        response.put("message", "Sample payment event sent successfully");
        response.put("paymentId", event.getPaymentId());

        return ResponseEntity.ok(response);
    }

    @PostMapping("/notification")
    public ResponseEntity<Map<String, String>> sendNotificationEvent(@RequestBody NotificationEvent event) {
        log.info("Received request to send notification event");

        if (event.getNotificationId() == null) {
            event.setNotificationId(UUID.randomUUID().toString());
        }
        if (event.getCreatedAt() == null) {
            event.setCreatedAt(LocalDateTime.now());
        }

        notificationEventProducer.sendNotificationEvent(event);

        Map<String, String> response = new HashMap<>();
        response.put("message", "Notification event sent successfully");
        response.put("notificationId", event.getNotificationId());

        return ResponseEntity.ok(response);
    }

    @PostMapping("/notification/sample")
    public ResponseEntity<Map<String, String>> sendSampleNotificationEvent() {
        log.info("Received request to send sample notification event");

        NotificationEvent event = NotificationEvent.builder()
                .notificationId(UUID.randomUUID().toString())
                .recipientId("user123")
                .message("Your payment has been processed successfully")
                .notificationType("SMS")
                .priority("HIGH")
                .createdAt(LocalDateTime.now())
                .sent(false)
                .build();

        notificationEventProducer.sendNotificationEvent(event);

        Map<String, String> response = new HashMap<>();
        response.put("message", "Sample notification event sent successfully");
        response.put("notificationId", event.getNotificationId());

        return ResponseEntity.ok(response);
    }

    @GetMapping("/health")
    public ResponseEntity<Map<String, String>> health() {
        Map<String, String> response = new HashMap<>();
        response.put("status", "UP");
        response.put("message", "Kafka service is running");
        return ResponseEntity.ok(response);
    }

}