package com.queueflow.messaging;

import com.queueflow.entity.Job;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class JobProcessor {
    private static final Logger log = LoggerFactory.getLogger(JobProcessor.class);

    public void process(Job job) {
        log.info("Simulating work for job {}", job.getId());
    }
}
