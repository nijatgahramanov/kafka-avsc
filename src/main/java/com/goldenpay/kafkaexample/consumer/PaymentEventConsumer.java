package com.goldenpay.kafkaexample.consumer;

import com.goldenpay.kafkaexample.avro.PaymentEventAvro;
import com.goldenpay.kafkaexample.mapper.AvroMapper;
import com.goldenpay.kafkaexample.model.NotificationEvent;
import com.goldenpay.kafkaexample.model.PaymentEvent;
import com.goldenpay.kafkaexample.producer.NotificationEventProducer;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.UUID;

@Slf4j
@Service
@RequiredArgsConstructor
public class PaymentEventConsumer {

    private final NotificationEventProducer notificationEventProducer;
    private final AvroMapper avroMapper;

    @KafkaListener(
            topics = "${kafka.topics.payment-events}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "paymentEventKafkaListenerContainerFactory"
    )
    public void consumePaymentEvent(
            @Payload PaymentEventAvro avroEvent,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        try {
            log.info("Received payment event with Avro schema: {} from partition: {} with offset: {}",
                    avroEvent.getPaymentId(), partition, offset);

            // Avro-nu model-ə çevir
            PaymentEvent event = avroMapper.fromAvro(avroEvent);

            processPaymentEvent(event);

            sendNotificationForPayment(event);

            log.info("Payment event processed successfully with Avro: {}", event.getPaymentId());

        } catch (Exception e) {
            log.error("Error processing payment event with Avro: {}", avroEvent.getPaymentId(), e);
            throw new RuntimeException("Failed to process payment event", e);
        }
    }

    private void processPaymentEvent(PaymentEvent event) {
        log.info("Processing payment: ID={}, Amount={} {}, Status={}",
                event.getPaymentId(),
                event.getAmount(),
                event.getCurrency(),
                event.getStatus());

        try {
            Thread.sleep(100);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    private void sendNotificationForPayment(PaymentEvent paymentEvent) {
        NotificationEvent notification = NotificationEvent.builder()
                .notificationId(UUID.randomUUID().toString())
                .recipientId(paymentEvent.getAccountNumber())
                .message(String.format("Payment %s of %s %s is %s",
                        paymentEvent.getPaymentId(),
                        paymentEvent.getAmount(),
                        paymentEvent.getCurrency(),
                        paymentEvent.getStatus()))
                .notificationType("SMS")
                .priority("HIGH")
                .createdAt(LocalDateTime.now())
                .sent(false)
                .build();

        log.info("Sending notification for payment: {}", paymentEvent.getPaymentId());
        notificationEventProducer.sendNotificationEvent(notification);
    }
}