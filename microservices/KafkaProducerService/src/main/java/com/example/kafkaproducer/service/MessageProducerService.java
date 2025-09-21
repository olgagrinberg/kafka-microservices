package com.example.kafkaproducer.service;

import com.example.kafkaproducer.model.Message;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.concurrent.CompletableFuture;

@Service
@Slf4j
@RequiredArgsConstructor
public class MessageProducerService {

    @Value("${app.kafka.topic}")
    private String topicName;

    private final KafkaTemplate<String, Object> kafkaTemplate;

    public void sendMessage(Message message) {
        try {
            CompletableFuture<SendResult<String, Object>> future =
                    kafkaTemplate.send(topicName, message.getId(), message);

            future.whenComplete((result, exception) -> {
                if (exception == null) {
                    log.info("Message sent successfully: {} with offset: {}",
                            message, result.getRecordMetadata().offset());
                } else {
                    log.error("Failed to send message: {}", message, exception);
                }
            });
        } catch (Exception e) {
            log.error("Error sending message: {}", message, e);
        }
    }
}
