package com.foodordering.routerservice;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.regex.Pattern;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.Binding.DestinationType;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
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
class RabbitReliabilityIntegrationTests {

	private static final String RABBITMQ_USER = "router-test";
	private static final String RABBITMQ_PASSWORD = "router-test";
	private static final byte[] BODY = "{\"orderId\":\"test-order\"}".getBytes(StandardCharsets.UTF_8);

	@Container
	private static final GenericContainer<?> rabbit = new GenericContainer<>(
			DockerImageName.parse("rabbitmq:4-management"))
			.withEnv("RABBITMQ_DEFAULT_USER", RABBITMQ_USER)
			.withEnv("RABBITMQ_DEFAULT_PASS", RABBITMQ_PASSWORD)
			.withExposedPorts(5672, 15672)
			.waitingFor(Wait.forLogMessage(".*Server startup complete.*", 1));

	@Autowired
	private ConfirmedRabbitPublisher publisher;

	@Autowired
	private ConnectionFactory connectionFactory;

	@Autowired
	private RabbitAdmin rabbitAdmin;

	@Autowired
	private RabbitTemplate rabbitTemplate;

	@Autowired
	private RouterProperties properties;

	@DynamicPropertySource
	static void rabbitProperties(DynamicPropertyRegistry registry) {
		registry.add("RABBITMQ_HOST", rabbit::getHost);
		registry.add("RABBITMQ_PORT", rabbit::getFirstMappedPort);
		registry.add("RABBITMQ_USER", () -> RABBITMQ_USER);
		registry.add("RABBITMQ_PASSWORD", () -> RABBITMQ_PASSWORD);
	}

	@BeforeEach
	void purgeQueues() {
		RouterProperties.Topology topology = properties.topology();
		rabbitAdmin.purgeQueue(topology.inputQueue(), true);
		topology.retryQueues().forEach(queue -> rabbitAdmin.purgeQueue(queue, true));
		rabbitAdmin.purgeQueue(topology.deadLetterQueue(), true);
	}

	@Test
	void declaresConfiguredDurableTopologyAndRoutesMessages() throws Exception {
		RouterProperties.Topology topology = properties.topology();
		String input = queueInfo(topology.inputQueue());
		assertJsonBoolean(input, "durable", true);
		assertJsonString(input, "type", "quorum");

		for (int index = 0; index < topology.retryQueues().size(); index++) {
			String retry = queueInfo(topology.retryQueues().get(index));
			assertJsonBoolean(retry, "durable", true);
			assertJsonString(retry, "type", "quorum");
			assertJsonNumber(
					retry, "x-message-ttl", properties.retry().delayTiers().get(index).toMillis());
			assertJsonString(retry, "x-dead-letter-exchange", topology.inputExchange());
			assertJsonString(retry, "x-dead-letter-routing-key", topology.inputRoutingKey());
			assertJsonString(retry, "x-dead-letter-strategy", "at-least-once");
			assertJsonString(retry, "x-overflow", "reject-publish");
		}

		String deadLetter = queueInfo(topology.deadLetterQueue());
		assertJsonBoolean(deadLetter, "durable", true);

		rabbitTemplate.send(topology.inputExchange(), topology.inputRoutingKey(), message());
		assertThat(receiveAndAcknowledge(topology.inputQueue()).getBody()).containsExactly(BODY);

		String retryQueue = topology.retryQueues().get(topology.retryQueues().size() - 1);
		rabbitTemplate.send(topology.retryExchange(), retryQueue, message());
		GetResponse retryMessage = receiveAndAcknowledge(retryQueue);
		assertThat(retryMessage).isNotNull();
		assertThat(retryMessage.getBody()).containsExactly(BODY);

		rabbitTemplate.send(topology.deadLetterExchange(), topology.deadLetterRoutingKey(), message());
		GetResponse deadLetterMessage = receiveAndAcknowledge(topology.deadLetterQueue());
		assertThat(deadLetterMessage).isNotNull();
		assertThat(deadLetterMessage.getBody()).containsExactly(BODY);
	}

	@Test
	void acknowledgesSourceOnlyAfterRetryIsConfirmedAndRoutable() throws Exception {
		RouterProperties.Topology topology = properties.topology();
		rabbitTemplate.send(topology.inputExchange(), topology.inputRoutingKey(), message());

		try (Connection connection = connectionFactory.createConnection();
				Channel channel = connection.createChannel(false)) {
			GetResponse delivery = pollForDelivery(channel, topology.inputQueue());
			assertThat(delivery).isNotNull();

			String retryQueue = topology.retryQueues().get(topology.retryQueues().size() - 1);
			publisher.publishRetryAndAcknowledge(
					toMessage(delivery),
					retryQueue,
					channel,
					delivery.getEnvelope().getDeliveryTag());

			assertThat(channel.basicGet(topology.inputQueue(), false)).isNull();
			GetResponse retry = receiveAndAcknowledge(retryQueue);
			assertThat(retry).isNotNull();
			assertThat(retry.getBody()).containsExactly(BODY);
			assertThat(retry.getProps().getHeaders().get("trace-id").toString()).isEqualTo("trace-test");
			assertThat(retry.getProps().getDeliveryMode()).isEqualTo(2);
		}
	}

	@Test
	void acknowledgesSourceOnlyAfterDeadLetterIsConfirmedAndRoutable() throws Exception {
		RouterProperties.Topology topology = properties.topology();
		rabbitTemplate.send(topology.inputExchange(), topology.inputRoutingKey(), message());

		try (Connection connection = connectionFactory.createConnection();
				Channel channel = connection.createChannel(false)) {
			GetResponse delivery = pollForDelivery(channel, topology.inputQueue());
			assertThat(delivery).isNotNull();

			publisher.publishDeadLetterAndAcknowledge(
					toMessage(delivery),
					channel,
					delivery.getEnvelope().getDeliveryTag());

			assertThat(channel.basicGet(topology.inputQueue(), false)).isNull();
			GetResponse deadLetter = receiveAndAcknowledge(topology.deadLetterQueue());
			assertThat(deadLetter).isNotNull();
			assertThat(deadLetter.getBody()).containsExactly(BODY);
			assertThat(deadLetter.getProps().getHeaders().get("trace-id").toString()).isEqualTo("trace-test");
		}
	}

	@Test
	void leavesSourceUnacknowledgedWhenDeadLetterPublicationIsUnroutable() throws Exception {
		RouterProperties.Topology topology = properties.topology();
		Binding binding = new Binding(
				topology.deadLetterQueue(),
				DestinationType.QUEUE,
				topology.deadLetterExchange(),
				topology.deadLetterRoutingKey(),
				null);
		rabbitTemplate.send(topology.inputExchange(), topology.inputRoutingKey(), message(1));
		rabbitAdmin.removeBinding(binding);

		Connection connection = connectionFactory.createConnection();
		Channel channel = connection.createChannel(false);
		try {
			GetResponse delivery = pollForDelivery(channel, topology.inputQueue());
			assertThat(delivery).isNotNull();

			assertThatThrownBy(() -> publisher.publishDeadLetterAndAcknowledge(
					toMessage(delivery),
					channel,
					delivery.getEnvelope().getDeliveryTag()))
					.isInstanceOf(IllegalStateException.class)
					.hasMessageContaining("unroutable");
			assertThat(channel.basicGet(topology.inputQueue(), false)).isNull();
			assertThat(rabbitTemplate.receive(topology.deadLetterQueue(), 100)).isNull();
		} finally {
			channel.abort();
			connection.close();
			rabbitAdmin.declareBinding(binding);
		}

		try (Connection redeliveryConnection = connectionFactory.createConnection();
				Channel redeliveryChannel = redeliveryConnection.createChannel(false)) {
			GetResponse redelivered = pollForDelivery(redeliveryChannel, topology.inputQueue());
			assertThat(redelivered).isNotNull();
			assertThat(redelivered.getBody()).containsExactly(BODY);
			assertThat(redelivered.getProps().getHeaders().get("x-retry-count")).isEqualTo(1);
			redeliveryChannel.basicAck(redelivered.getEnvelope().getDeliveryTag(), false);
		}
	}

	@Test
	void leavesSourceUnacknowledgedAndPreservesRetryCountWhenRetryPublicationIsUnroutable()
			throws Exception {
		RouterProperties.Topology topology = properties.topology();
		String retryQueue = topology.retryQueues().get(0);
		Binding binding = new Binding(
				retryQueue,
				DestinationType.QUEUE,
				topology.retryExchange(),
				retryQueue,
				null);
		rabbitTemplate.send(topology.inputExchange(), topology.inputRoutingKey(), message(1));
		rabbitAdmin.removeBinding(binding);

		Connection connection = connectionFactory.createConnection();
		Channel channel = connection.createChannel(false);
		try {
			GetResponse delivery = pollForDelivery(channel, topology.inputQueue());
			assertThat(delivery).isNotNull();

			assertThatThrownBy(() -> publisher.publishRetryAndAcknowledge(
					toMessage(delivery),
					retryQueue,
					channel,
					delivery.getEnvelope().getDeliveryTag()))
					.isInstanceOf(IllegalStateException.class)
					.hasMessageContaining("unroutable");
			assertThat(channel.basicGet(topology.inputQueue(), false)).isNull();
			assertThat(rabbitTemplate.receive(retryQueue, 100)).isNull();
		} finally {
			channel.abort();
			connection.close();
			rabbitAdmin.declareBinding(binding);
		}

		try (Connection redeliveryConnection = connectionFactory.createConnection();
				Channel redeliveryChannel = redeliveryConnection.createChannel(false)) {
			GetResponse redelivered = pollForDelivery(redeliveryChannel, topology.inputQueue());
			assertThat(redelivered).isNotNull();
			assertThat(redelivered.getBody()).containsExactly(BODY);
			assertThat(redelivered.getProps().getHeaders().get("x-retry-count")).isEqualTo(1);
			redeliveryChannel.basicAck(redelivered.getEnvelope().getDeliveryTag(), false);
		}
	}

	private String queueInfo(String queueName) {
		String credentials = Base64.getEncoder().encodeToString(
				(RABBITMQ_USER + ":" + RABBITMQ_PASSWORD).getBytes(StandardCharsets.UTF_8));
		URI uri = URI.create("http://" + rabbit.getHost() + ":" + rabbit.getMappedPort(15672)
				+ "/api/queues/%2F/" + queueName);
		HttpRequest request = HttpRequest.newBuilder(uri)
				.header("Authorization", "Basic " + credentials)
				.GET()
				.build();
		try {
			HttpResponse<String> response = HttpClient.newHttpClient().send(
					request, HttpResponse.BodyHandlers.ofString());
			assertThat(response.statusCode()).isEqualTo(200);
			return response.body();
		} catch (IOException exception) {
			throw new IllegalStateException("Could not read RabbitMQ queue details.", exception);
		} catch (InterruptedException exception) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Interrupted while reading RabbitMQ queue details.", exception);
		}
	}

	private static void assertJsonString(String json, String name, String value) {
		assertThat(Pattern.compile(
				"\"" + Pattern.quote(name) + "\"\\s*:\\s*\"" + Pattern.quote(value) + "\"")
				.matcher(json)
				.find())
				.isTrue();
	}

	private static void assertJsonBoolean(String json, String name, boolean value) {
		assertThat(Pattern.compile(
				"\"" + Pattern.quote(name) + "\"\\s*:\\s*" + value)
				.matcher(json)
				.find())
				.isTrue();
	}

	private static void assertJsonNumber(String json, String name, long value) {
		assertThat(Pattern.compile(
				"\"" + Pattern.quote(name) + "\"\\s*:\\s*" + value + "(?:\\D|$)")
				.matcher(json)
				.find())
				.as("JSON field %s should equal %s in %s", name, value, json)
				.isTrue();
	}

	private static Message message() {
		return message(null);
	}

	private static Message message(Integer retryCount) {
		MessageProperties messageProperties = new MessageProperties();
		messageProperties.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
		messageProperties.setContentType(MessageProperties.CONTENT_TYPE_JSON);
		messageProperties.setHeader("trace-id", "trace-test");
		if (retryCount != null) {
			messageProperties.setHeader("x-retry-count", retryCount);
		}
		return new Message(BODY, messageProperties);
	}

	private static Message toMessage(GetResponse delivery) {
		MessageProperties messageProperties = new MessageProperties();
		Map<String, Object> headers = delivery.getProps().getHeaders();
		if (headers != null) {
			messageProperties.getHeaders().putAll(new HashMap<>(headers));
		}
		messageProperties.setContentType(delivery.getProps().getContentType());
		messageProperties.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
		return new Message(delivery.getBody(), messageProperties);
	}

	private static GetResponse pollForDelivery(Channel channel, String queue)
			throws IOException, InterruptedException {
		long deadline = System.nanoTime() + 2_000_000_000L;
		while (System.nanoTime() < deadline) {
			GetResponse delivery = channel.basicGet(queue, false);
			if (delivery != null) {
				return delivery;
			}
			Thread.sleep(20);
		}
		return null;
	}

	private GetResponse receiveAndAcknowledge(String queue) throws Exception {
		try (Connection connection = connectionFactory.createConnection();
				Channel channel = connection.createChannel(false)) {
			GetResponse delivery = pollForDelivery(channel, queue);
			if (delivery != null) {
				channel.basicAck(delivery.getEnvelope().getDeliveryTag(), false);
			}
			return delivery;
		}
	}
}
