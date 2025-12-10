package com.goldenpay.kafkaexample.producer;

import com.goldenpay.kafkaexample.avro.PaymentEventAvro;
import com.goldenpay.kafkaexample.mapper.AvroMapper;
import com.goldenpay.kafkaexample.model.PaymentEvent;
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
public class PaymentEventProducer {

    private final KafkaTemplate<String, PaymentEventAvro> kafkaTemplate;
    private final AvroMapper avroMapper;

    @Value("${kafka.topics.payment-events}")
    private String topic;

    public void sendPaymentEvent(PaymentEvent event) {
        try {
            log.info("Sending payment event with Avro schema: {}", event.getPaymentId());

            // Model-i Avro-ya çevir
            PaymentEventAvro avroEvent = avroMapper.toAvro(event);

            CompletableFuture<SendResult<String, PaymentEventAvro>> future =
                    kafkaTemplate.send(topic, event.getPaymentId(), avroEvent);

            future.whenComplete((result, ex) -> {
                if (ex == null) {
                    log.info("Payment event sent successfully with Avro: {} to partition: {} with offset: {}",
                            event.getPaymentId(),
                            result.getRecordMetadata().partition(),
                            result.getRecordMetadata().offset());
                } else {
                    log.error("Failed to send payment event with Avro: {}", event.getPaymentId(), ex);
                }
            });

        } catch (Exception e) {
            log.error("Error sending payment event with Avro: {}", event.getPaymentId(), e);
            throw new RuntimeException("Failed to send payment event - Schema validation may have failed", e);
        }
    }

    public CompletableFuture<SendResult<String, PaymentEventAvro>> sendPaymentEventAsync(PaymentEvent event) {
        log.info("Sending payment event asynchronously with Avro schema: {}", event.getPaymentId());

        // Model-i Avro-ya çevir
        PaymentEventAvro avroEvent = avroMapper.toAvro(event);

        CompletableFuture<SendResult<String, PaymentEventAvro>> future =
                kafkaTemplate.send(topic, event.getPaymentId(), avroEvent);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                log.info("Payment event sent successfully with Avro: {} to partition: {} with offset: {}",
                        event.getPaymentId(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
            } else {
                log.error("Failed to send payment event with Avro: {}", event.getPaymentId(), ex);
            }
        });

        return future;
    }

}