package com.queueflow.entity;

public enum OutboxDestination {
    MAIN,
    RETRY,
    DLQ
}
