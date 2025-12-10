package com.goldenpay.kafkaexample.mapper;

import com.goldenpay.kafkaexample.avro.*;
import com.goldenpay.kafkaexample.model.NotificationEvent;
import com.goldenpay.kafkaexample.model.PaymentEvent;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;

@Component
public class AvroMapper {

    // PaymentEvent -> PaymentEventAvro
    public PaymentEventAvro toAvro(PaymentEvent event) {
        return PaymentEventAvro.newBuilder()
                .setPaymentId(event.getPaymentId())
                .setAccountNumber(event.getAccountNumber())
                .setAmount(event.getAmount())
                .setCurrency(event.getCurrency())
                .setStatus(PaymentStatus.valueOf(event.getStatus()))
                .setDescription(event.getDescription())
                .setTimestamp(localDateTimeToInstant(event.getTimestamp()))
                .setTransactionType(TransactionType.valueOf(event.getTransactionType()))
                .build();
    }

    // PaymentEventAvro -> PaymentEvent
    public PaymentEvent fromAvro(PaymentEventAvro avro) {
        return PaymentEvent.builder()
                .paymentId(avro.getPaymentId().toString())
                .accountNumber(avro.getAccountNumber().toString())
                .amount(avro.getAmount())
                .currency(avro.getCurrency().toString())
                .status(avro.getStatus().toString())
                .description(avro.getDescription() != null ? avro.getDescription().toString() : null)
                .timestamp(instantToLocalDateTime(avro.getTimestamp()))
                .transactionType(avro.getTransactionType().toString())
                .build();
    }

    // NotificationEvent -> NotificationEventAvro
    public NotificationEventAvro toAvro(NotificationEvent event) {
        return NotificationEventAvro.newBuilder()
                .setNotificationId(event.getNotificationId())
                .setRecipientId(event.getRecipientId())
                .setMessage(event.getMessage())
                .setNotificationType(NotificationType.valueOf(event.getNotificationType()))
                .setPriority(NotificationPriority.valueOf(event.getPriority()))
                .setCreatedAt(localDateTimeToInstant(event.getCreatedAt()))
                .setSent(event.isSent())
                .build();
    }

    // NotificationEventAvro -> NotificationEvent
    public NotificationEvent fromAvro(NotificationEventAvro avro) {
        return NotificationEvent.builder()
                .notificationId(avro.getNotificationId().toString())
                .recipientId(avro.getRecipientId().toString())
                .message(avro.getMessage().toString())
                .notificationType(avro.getNotificationType().toString())
                .priority(avro.getPriority().toString())
                .createdAt(instantToLocalDateTime(avro.getCreatedAt()))
                .sent(avro.getSent())
                .build();
    }

    private Instant localDateTimeToInstant(LocalDateTime dateTime) {
        if (dateTime == null) {
            return Instant.now();
        }
        return dateTime.atZone(ZoneId.systemDefault()).toInstant();
    }

    private LocalDateTime instantToLocalDateTime(Instant instant) {
        if (instant == null) {
            return LocalDateTime.now();
        }
        return LocalDateTime.ofInstant(instant, ZoneId.systemDefault());
    }
}