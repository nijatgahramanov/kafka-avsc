package com.goldenpay.kafkaexample.consumer;

import com.goldenpay.kafkaexample.avro.NotificationEventAvro;
import com.goldenpay.kafkaexample.mapper.AvroMapper;
import com.goldenpay.kafkaexample.model.NotificationEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Slf4j
@Service
@RequiredArgsConstructor
public class NotificationEventConsumer {

    private final AvroMapper avroMapper;

    @KafkaListener(
            topics = "${kafka.topics.notification-events}",
            groupId = "${spring.kafka.consumer.group-id}",
            containerFactory = "notificationEventKafkaListenerContainerFactory"
    )
    public void consumeNotificationEvent(
            @Payload NotificationEventAvro avroEvent,
            @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {

        try {
            log.info("Received notification event with Avro schema: {} from partition: {} with offset: {}",
                    avroEvent.getNotificationId(), partition, offset);

            NotificationEvent event = avroMapper.fromAvro(avroEvent);

            processNotificationEvent(event);

            log.info("Notification event processed successfully with Avro: {}", event.getNotificationId());

        } catch (Exception e) {
            log.error("Error processing notification event with Avro: {}", avroEvent.getNotificationId(), e);
            throw new RuntimeException("Failed to process notification event", e);
        }
    }

    private void processNotificationEvent(NotificationEvent event) {
        log.info("Processing notification: ID={}, Type={}, Priority={}, Message={}",
                event.getNotificationId(),
                event.getNotificationType(),
                event.getPriority(),
                event.getMessage());

        try {
            Thread.sleep(50);
            log.info("Notification sent successfully to: {}", event.getRecipientId());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}