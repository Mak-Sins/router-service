package com.foodordering.routerservice;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.web.servlet.MockMvc;

@SpringBootTest(properties = {
		"RABBITMQ_HOST=127.0.0.1",
		"RABBITMQ_PORT=1",
		"RABBITMQ_USER=router-test",
		"RABBITMQ_PASSWORD=router-test",
		"RABBITMQ_CONNECTION_TIMEOUT=500ms",
		"ONLINE_ORDER_SERVICE_URL=http://localhost:18081",
		"IN_STORE_ORDER_SERVICE_URL=http://localhost:18082",
		"spring.rabbitmq.listener.simple.auto-startup=false"
})
@AutoConfigureMockMvc
class RabbitUnavailableReadinessTests {

	@Autowired
	private MockMvc mockMvc;

	@Test
	void reportsNotReadyWhenRabbitMqIsUnavailable() throws Exception {
		mockMvc.perform(get("/actuator/health/readiness"))
				.andExpect(status().isServiceUnavailable())
				.andExpect(jsonPath("$.status").value("DOWN"));
	}
}
