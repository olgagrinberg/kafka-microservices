package com.example.kafkaconsumer.service;
import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicLong;

import com.example.kafkaconsumer.model.Message;

@Service
@Slf4j
public class MessageConsumerService {

    private final AtomicLong messageCounter = new AtomicLong(0);
    private final AtomicLong alertCounter = new AtomicLong(0);
    private final AtomicLong notificationCounter = new AtomicLong(0);
    private final ObjectMapper objectMapper = new ObjectMapper();

    @KafkaListener(topics = "${app.kafka.topic}", groupId = "${spring.kafka.consumer.group-id}")
    public void consume(@Payload Object message,
                        @Header(KafkaHeaders.RECEIVED_KEY) String key,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                        @Header(KafkaHeaders.OFFSET) long offset,
                        Acknowledgment acknowledgment) {

        long messageCount = messageCounter.incrementAndGet();

        try {
            log.info("Received message #{} - Key: {}, Partition: {}, Offset: {}",
                    messageCount, key, partition, offset);

            // Try to convert to Message object
            try {
                String jsonString = objectMapper.writeValueAsString(message);
                Message msg = objectMapper.readValue(jsonString, Message.class);
                handleMessageObject(msg);
            } catch (Exception e) {
                log.warn("Could not parse message as Message object, treating as generic: {}",
                        message);
                handleGenericMessage(message);
            }

            // Acknowledge message processing
            acknowledgment.acknowledge();
            log.info("Message #{} processed and acknowledged successfully", messageCount);

        } catch (Exception e) {
            log.error("Error processing message #{}: {}", messageCount, message, e);
            // Acknowledge to avoid reprocessing in this example
            acknowledgment.acknowledge();
        }
    }

    private void handleMessageObject(Message message) {
        log.info("Processing Message object: {}", message);

        // Handle different message types
        if (message.getMessageType() != null) {
            switch (message.getMessageType()) {
                case ALERT:
                    handleAlert(message);
                    break;
                case NOTIFICATION:
                    handleNotification(message);
                    break;
                case SYSTEM:
                    handleSystemMessage(message);
                    break;
                case USER_ACTION:
                    handleUserAction(message);
                    break;
                default:
                    handleTextMessage(message);
            }
        } else {
            handleTextMessage(message);
        }
    }

    private void handleAlert(Message message) {
        alertCounter.incrementAndGet();
        log.warn("🚨 ALERT: {} from {}", message.getContent(), message.getSender());
        // Add the alert-specific processing logic here
    }

    private void handleNotification(Message message) {
        notificationCounter.incrementAndGet();
        log.info("🔔 NOTIFICATION: {} from {}", message.getContent(), message.getSender());
        // Add the notification-specific processing logic here
    }

    private void handleSystemMessage(Message message) {
        log.info("⚙️ SYSTEM: {} from {}", message.getContent(), message.getSender());
        // Add the system message processing logic here
    }

    private void handleUserAction(Message message) {
        log.info("👤 USER ACTION: {} from {}", message.getContent(), message.getSender());
        // Add the user action processing logic here
    }

    private void handleTextMessage(Message message) {
        log.info("💬 TEXT: {} from {}", message.getContent(), message.getSender());

        // Example: Check for urgent content
        if (message.getContent() != null && message.getContent().toLowerCase().contains("urgent")) {
            log.warn("Urgent message detected: {}", message.getContent());
        }
    }

    private void handleGenericMessage(Object message) {
        log.info("Processing generic message: {}", message);
        // Add the generic message processing logic here
    }

    public long getProcessedMessageCount() {
        return messageCounter.get();
    }

    public long getAlertCount() {
        return alertCounter.get();
    }

    public long getNotificationCount() {
        return notificationCounter.get();
    }
}