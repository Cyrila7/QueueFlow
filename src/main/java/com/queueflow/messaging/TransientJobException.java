package com.queueflow.messaging;

public class TransientJobException extends RuntimeException {
    public TransientJobException(String message) {
        super(message);
    }
}
