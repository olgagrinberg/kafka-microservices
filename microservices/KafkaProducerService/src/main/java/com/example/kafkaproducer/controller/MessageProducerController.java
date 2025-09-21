package com.example.kafkaproducer.controller;

import com.example.kafkaproducer.model.Message;
import com.example.kafkaproducer.model.MessageType;
import com.example.kafkaproducer.service.MessageProducerService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.util.UUID;

@RestController
@RequestMapping("/api/messages")
@RequiredArgsConstructor
@Slf4j
@CrossOrigin(origins = "*")
public class MessageProducerController {
    private final MessageProducerService messageProducerService;

    @PostMapping("/send")
    public ResponseEntity<String> sendMessage(@RequestBody Message message) {
        if (message.getId() == null || message.getId().isEmpty()) {
            message.setId(UUID.randomUUID().toString());
        }

        messageProducerService.sendMessage(message);
        return ResponseEntity.ok("Message sent successfully with ID: " + message.getId());
    }

    @PostMapping("/send-notification")
    public ResponseEntity<String> sendNotification(@RequestBody Message message) {
        if (message.getId() == null || message.getId().isEmpty()) {
            message.setId(UUID.randomUUID().toString());
        }
        message.setMessageType(MessageType.NOTIFICATION);

        messageProducerService.sendMessage(message);
        return ResponseEntity.ok("Notification sent successfully with ID: " + message.getId());
    }

    @PostMapping("/send-alert")
    public ResponseEntity<String> sendAlert(@RequestBody Message message) {
        if (message.getId() == null || message.getId().isEmpty()) {
            message.setId(UUID.randomUUID().toString());
        }
        message.setMessageType(MessageType.ALERT);

        messageProducerService.sendMessage(message);
        return ResponseEntity.ok("Alert sent successfully with ID: " + message.getId());
    }

    @PostMapping("/send-string")
    public ResponseEntity<String> sendStringMessage(@RequestBody String content) {
       Message message = Message.builder()
               .id(UUID.randomUUID().toString())
               .content(content)
               .sender("system")
               .timestamp(LocalDateTime.now()).build();
        messageProducerService.sendMessage(message);
        return ResponseEntity.ok("String message sent successfully");
    }

    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("Producer service is healthy");
    }
}
