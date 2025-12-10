package com.goldenpay.kafkaexample.producer;

import com.goldenpay.kafkaexample.avro.NotificationEventAvro;
import com.goldenpay.kafkaexample.mapper.AvroMapper;
import com.goldenpay.kafkaexample.model.NotificationEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationEventProducer {

    private final KafkaTemplate<String, NotificationEventAvro> kafkaTemplate;
    private final AvroMapper avroMapper;

    @Value("${kafka.topics.notification-events}")
    private String topic;

    public void sendNotificationEvent(NotificationEvent event) {
        try {
            log.info("Sending notification event with Avro schema: {}", event.getNotificationId());

            // Model-i Avro-ya çevir
            NotificationEventAvro avroEvent = avroMapper.toAvro(event);

            CompletableFuture<SendResult<String, NotificationEventAvro>> future =
                    kafkaTemplate.send(topic, event.getNotificationId(), avroEvent);

            future.whenComplete((result, ex) -> {
                if (ex == null) {
                    log.info("Notification event sent successfully with Avro: {} to partition: {} with offset: {}",
                            event.getNotificationId(),
                            result.getRecordMetadata().partition(),
                            result.getRecordMetadata().offset());
                } else {
                    log.error("Failed to send notification event with Avro: {}", event.getNotificationId(), ex);
                }
            });

        } catch (Exception e) {
            log.error("Error sending notification event with Avro: {}", event.getNotificationId(), e);
            throw new RuntimeException("Failed to send notification event - Schema validation may have failed", e);
        }
    }

    public CompletableFuture<SendResult<String, NotificationEventAvro>> sendNotificationEventAsync(NotificationEvent event) {
        log.info("Sending notification event asynchronously with Avro schema: {}", event.getNotificationId());

        // Model-i Avro-ya çevir
        NotificationEventAvro avroEvent = avroMapper.toAvro(event);

        CompletableFuture<SendResult<String, NotificationEventAvro>> future =
                kafkaTemplate.send(topic, event.getNotificationId(), avroEvent);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Notification event sent successfully with Avro: {} to partition: {} with offset: {}",
                        event.getNotificationId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send notification event with Avro: {}", event.getNotificationId(), ex);
            }
        });

        return future;
    }
}