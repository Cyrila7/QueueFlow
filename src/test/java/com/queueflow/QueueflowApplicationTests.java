package com.queueflow;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = "queueflow.outbox.scheduling.enabled=false")
class QueueflowApplicationTests {

	@Test
	void contextLoads() {
	}

}
