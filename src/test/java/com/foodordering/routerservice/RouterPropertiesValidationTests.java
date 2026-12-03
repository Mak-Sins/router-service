package com.foodordering.routerservice;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.context.annotation.Configuration;

class RouterPropertiesValidationTests {

	private ApplicationContextRunner propertiesContext(String... overrides) {
		return new ApplicationContextRunner()
				.withUserConfiguration(PropertiesConfiguration.class)
				.withPropertyValues(
						"router.rabbitmq.host=localhost",
						"router.rabbitmq.port=5672",
						"router.rabbitmq.username=router-test",
						"router.rabbitmq.password=router-test",
						"router.rabbitmq.connection-timeout=2s",
						"router.rabbitmq.publisher-confirm-timeout=5s",
						"router.online-order-service-url=http://localhost:18081",
						"router.in-store-order-service-url=http://localhost:18082",
						"router.http.connect-timeout=1s",
						"router.http.response-timeout=3s",
						"router.retry.max-retries=3",
						"router.retry.delay-tiers=1s,5s,15s,30s,60s",
						"router.retry.retry-after-max=60s",
						"router.topology.input-exchange=orders.input.exchange",
						"router.topology.input-routing-key=orders.input",
						"router.topology.input-queue=orders.input",
						"router.topology.retry-exchange=orders.retry.exchange",
						"router.topology.retry-queues=orders.retry.1s,orders.retry.5s,orders.retry.15s,orders.retry.30s,orders.retry.60s",
						"router.topology.dead-letter-exchange=orders.dead-letter.exchange",
						"router.topology.dead-letter-routing-key=orders.dead-letter",
						"router.topology.dead-letter-queue=orders.dead-letter")
				.withPropertyValues(overrides);
	}

	@Test
	void acceptsValidConfiguration() {
		propertiesContext().run(context -> {
			assertThat(context).hasNotFailed();
			assertThat(context).hasSingleBean(RouterProperties.class);
		});
	}

	@Test
	void rejectsMissingRabbitCredentials() {
		propertiesContext("router.rabbitmq.password=").run(context ->
				assertThat(context).hasFailed());
	}

	@Test
	void rejectsNonHttpDestinationUrls() {
		propertiesContext("router.online-order-service-url=file:/orders").run(context ->
				assertThat(context).hasFailed());
	}

	@Test
	void rejectsNonPositiveHttpTimeouts() {
		propertiesContext("router.http.connect-timeout=0s").run(context ->
				assertThat(context).hasFailed());
	}

	@Test
	void rejectsNonPositivePublisherConfirmTimeouts() {
		propertiesContext("router.rabbitmq.publisher-confirm-timeout=0s").run(context ->
				assertThat(context).hasFailed());
	}

	@Test
	void rejectsRetryQueuesWithoutMatchingDelayTiers() {
		propertiesContext("router.topology.retry-queues=orders.retry.1s,orders.retry.5s")
				.run(context -> assertThat(context).hasFailed());
	}

	@Test
	void failsApplicationStartupWhenRequiredEnvironmentConfigurationIsMissing() {
		new ApplicationContextRunner()
				.withUserConfiguration(RouterServiceApplication.class)
				.withPropertyValues(
						"RABBITMQ_HOST=localhost",
						"RABBITMQ_USER=router-test",
						"ONLINE_ORDER_SERVICE_URL=http://localhost:18081",
						"IN_STORE_ORDER_SERVICE_URL=http://localhost:18082")
				.run(context -> assertThat(context).hasFailed());
	}

	@Configuration(proxyBeanMethods = false)
	@EnableConfigurationProperties(RouterProperties.class)
	static class PropertiesConfiguration {
	}
}
