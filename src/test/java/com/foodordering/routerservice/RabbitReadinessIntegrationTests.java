package com.foodordering.routerservice;

import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

@Testcontainers
@SpringBootTest(properties = {
		"ONLINE_ORDER_SERVICE_URL=http://localhost:18081",
		"IN_STORE_ORDER_SERVICE_URL=http://localhost:18082",
		"spring.rabbitmq.listener.simple.auto-startup=false"
})
@AutoConfigureMockMvc
class RabbitReadinessIntegrationTests {

	private static final String RABBITMQ_USER = "router-test";
	private static final String RABBITMQ_PASSWORD = "router-test";

	@Container
	private static final GenericContainer<?> rabbit = new GenericContainer<>(
			DockerImageName.parse("rabbitmq:4-management"))
			.withEnv("RABBITMQ_DEFAULT_USER", RABBITMQ_USER)
			.withEnv("RABBITMQ_DEFAULT_PASS", RABBITMQ_PASSWORD)
			.withExposedPorts(5672)
			.waitingFor(Wait.forLogMessage(".*Server startup complete.*", 1));

	@Autowired
	private MockMvc mockMvc;

	@DynamicPropertySource
	static void rabbitProperties(DynamicPropertyRegistry registry) {
		registry.add("RABBITMQ_HOST", rabbit::getHost);
		registry.add("RABBITMQ_PORT", rabbit::getFirstMappedPort);
		registry.add("RABBITMQ_USER", () -> RABBITMQ_USER);
		registry.add("RABBITMQ_PASSWORD", () -> RABBITMQ_PASSWORD);
	}

	@Test
	void reportsReadyWhenRabbitMqIsAvailable() throws Exception {
		mockMvc.perform(get("/actuator/health/readiness"))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.status").value("UP"));
	}
}
