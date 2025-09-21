package com.example.kafkaconsumer.controller;

import com.example.kafkaconsumer.service.MessageConsumerService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.CrossOrigin;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/consumer")
@RequiredArgsConstructor
@Slf4j
@CrossOrigin(origins = "*")
public class MessageConsumerController {
    private final MessageConsumerService messageConsumerService;

    @GetMapping("/health")
    public ResponseEntity<String> health() {
        return ResponseEntity.ok("Consumer service is healthy");
    }

    @GetMapping("/stats")
    public ResponseEntity<Map<String, Object>> getStats() {
        Map<String, Object> stats = new HashMap<>();
        stats.put("totalMessages", messageConsumerService.getProcessedMessageCount());
        stats.put("alertMessages", messageConsumerService.getAlertCount());
        stats.put("notificationMessages", messageConsumerService.getNotificationCount());

        return ResponseEntity.ok(stats);
    }
}