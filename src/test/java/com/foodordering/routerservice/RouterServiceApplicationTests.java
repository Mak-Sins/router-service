package com.foodordering.routerservice;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = {
		"RABBITMQ_HOST=localhost",
		"RABBITMQ_USER=router-test",
		"RABBITMQ_PASSWORD=router-test",
		"ONLINE_ORDER_SERVICE_URL=http://localhost:18081",
		"IN_STORE_ORDER_SERVICE_URL=http://localhost:18082",
		"spring.rabbitmq.listener.simple.auto-startup=false"
})
class RouterServiceApplicationTests {

	@Test
	void contextLoads() {
	}
}
