package com.example.kafkaproducer.model;

import com.fasterxml.jackson.annotation.JsonValue;

public enum MessageType {
    TEXT("text"),
    NOTIFICATION("notification"),
    ALERT("alert"),
    SYSTEM("system"),
    USER_ACTION("user_action");

    private final String value;

    MessageType(String value) {
        this.value = value;
    }

    @JsonValue
    public String getValue() {
        return value;
    }

    public static MessageType fromValue(String value) {
        for (MessageType type : MessageType.values()) {
            if (type.value.equalsIgnoreCase(value)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknown message type: " + value);
    }
}