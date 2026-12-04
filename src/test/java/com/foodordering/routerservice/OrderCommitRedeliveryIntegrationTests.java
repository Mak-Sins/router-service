package com.foodordering.routerservice;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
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
@SpringBootTest(properties = "spring.rabbitmq.listener.simple.auto-startup=false")
class OrderCommitRedeliveryIntegrationTests {

	private static final String RABBITMQ_USER = "router-test";
	private static final String RABBITMQ_PASSWORD = "router-test";
	private static final String ORDER_ID = "123e4567-e89b-12d3-a456-426614174000";
	private static final Pattern ORDER_ID_PATTERN = Pattern.compile("\"orderId\"\\s*:\\s*\"([^\"]+)\"");
	private static final byte[] ORDER = ("{\"schemaVersion\":1,\"orderId\":\"" + ORDER_ID
			+ "\",\"submittedAt\":\"2026-12-04T12:00:00Z\",\"orderType\":\"ONLINE\","
			+ "\"items\":[{\"productId\":\"burger-1\",\"quantity\":1}]}")
			.getBytes(StandardCharsets.UTF_8);
	private static final CountDownLatch FIRST_ORDER_COMMITTED = new CountDownLatch(1);
	private static final CountDownLatch RELEASE_FIRST_RESPONSE = new CountDownLatch(1);
	private static final Set<String> PERSISTED_ORDER_IDS = ConcurrentHashMap.newKeySet();
	private static final AtomicInteger DOWNSTREAM_CALLS = new AtomicInteger();
	private static final HttpServer downstreamServer = startDownstreamServer();

	@Container
	private static final GenericContainer<?> rabbit = new GenericContainer<>(
			DockerImageName.parse("rabbitmq:4-management"))
			.withEnv("RABBITMQ_DEFAULT_USER", RABBITMQ_USER)
			.withEnv("RABBITMQ_DEFAULT_PASS", RABBITMQ_PASSWORD)
			.withExposedPorts(5672)
			.waitingFor(Wait.forLogMessage(".*Server startup complete.*", 1));

	@Autowired
	private ConnectionFactory connectionFactory;

	@Autowired
	private RabbitAdmin rabbitAdmin;

	@Autowired
	private RabbitTemplate rabbitTemplate;

	@Autowired
	private OrderDeliveryListener listener;

	@Autowired
	private RouterProperties properties;

	@DynamicPropertySource
	static void configureServices(DynamicPropertyRegistry registry) {
		registry.add("RABBITMQ_HOST", rabbit::getHost);
		registry.add("RABBITMQ_PORT", rabbit::getFirstMappedPort);
		registry.add("RABBITMQ_USER", () -> RABBITMQ_USER);
		registry.add("RABBITMQ_PASSWORD", () -> RABBITMQ_PASSWORD);
		registry.add("ONLINE_ORDER_SERVICE_URL", OrderCommitRedeliveryIntegrationTests::serviceUrl);
		registry.add("IN_STORE_ORDER_SERVICE_URL", () -> "http://127.0.0.1:18082");
		registry.add("ROUTER_HTTP_RESPONSE_TIMEOUT", () -> "5s");
	}

	@AfterAll
	static void stopDownstreamServer() {
		RELEASE_FIRST_RESPONSE.countDown();
		downstreamServer.stop(0);
	}

	@BeforeEach
	void purgeQueues() {
		RouterProperties.Topology topology = properties.topology();
		rabbitAdmin.purgeQueue(topology.inputQueue(), false);
		topology.retryQueues().forEach(queue -> rabbitAdmin.purgeQueue(queue, false));
		rabbitAdmin.purgeQueue(topology.deadLetterQueue(), false);
	}

	@Test
	void waitsForDownstreamCommitBeforeAcknowledgingAndHandlesDuplicateOrderIdempotently()
			throws Exception {
		ExecutorService executor = Executors.newSingleThreadExecutor();
		RouterProperties.Topology topology = properties.topology();
		try {
			publishOrder(topology);
			try (Connection connection = connectionFactory.createConnection();
					Channel channel = connection.createChannel(false)) {
				GetResponse firstDelivery = pollForDelivery(channel, topology.inputQueue());
				assertThat(firstDelivery).isNotNull();
				AtomicInteger ackAttempts = new AtomicInteger();
				Channel lostAckChannel = observingAcknowledgments(channel, ackAttempts, true);
				Future<?> firstAttempt = executor.submit(() -> {
					listener.receive(toMessage(firstDelivery), lostAckChannel);
					return null;
				});

				assertThat(FIRST_ORDER_COMMITTED.await(2, TimeUnit.SECONDS)).isTrue();
				assertThat(PERSISTED_ORDER_IDS).containsExactly(ORDER_ID);
				assertThat(ackAttempts).hasValue(0);

				RELEASE_FIRST_RESPONSE.countDown();
				firstAttempt.get(5, TimeUnit.SECONDS);
				assertThat(ackAttempts).hasValue(1);
				channel.basicNack(firstDelivery.getEnvelope().getDeliveryTag(), false, true);
			}

			try (Connection connection = connectionFactory.createConnection();
					Channel channel = connection.createChannel(false)) {
				GetResponse redelivered = pollForDelivery(channel, topology.inputQueue());
				assertThat(redelivered).isNotNull();
				assertThat(redelivered.getEnvelope().isRedeliver()).isTrue();
				assertThat(redelivered.getProps().getHeaders().get("x-retry-count")).isEqualTo(1);
				AtomicInteger acknowledgments = new AtomicInteger();
				listener.receive(
						toMessage(redelivered),
						observingAcknowledgments(channel, acknowledgments, false));

				assertThat(acknowledgments).hasValue(1);
				assertThat(PERSISTED_ORDER_IDS).containsExactly(ORDER_ID);
				assertThat(DOWNSTREAM_CALLS).hasValue(2);
				assertThat(channel.basicGet(topology.inputQueue(), false)).isNull();
			}
		} finally {
			RELEASE_FIRST_RESPONSE.countDown();
			executor.shutdownNow();
		}
	}

	private void publishOrder(RouterProperties.Topology topology) {
		MessageProperties messageProperties = new MessageProperties();
		messageProperties.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
		messageProperties.setContentType(MessageProperties.CONTENT_TYPE_JSON);
		messageProperties.setHeader("x-retry-count", 1);
		rabbitTemplate.send(
				topology.inputExchange(),
				topology.inputRoutingKey(),
				new Message(ORDER, messageProperties));
	}

	private static Message toMessage(GetResponse delivery) {
		MessageProperties messageProperties = new MessageProperties();
		Map<String, Object> headers = delivery.getProps().getHeaders();
		if (headers != null) {
			messageProperties.getHeaders().putAll(headers);
		}
		messageProperties.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
		messageProperties.setContentType(delivery.getProps().getContentType());
		messageProperties.setDeliveryTag(delivery.getEnvelope().getDeliveryTag());
		messageProperties.setRedelivered(delivery.getEnvelope().isRedeliver());
		return new Message(delivery.getBody(), messageProperties);
	}

	private static Channel observingAcknowledgments(
			Channel delegate, AtomicInteger acknowledgments, boolean suppressAcknowledgment) {
		return (Channel) Proxy.newProxyInstance(
				Channel.class.getClassLoader(),
				new Class<?>[] {Channel.class},
				(proxy, method, arguments) -> {
					if ("basicAck".equals(method.getName())) {
						acknowledgments.incrementAndGet();
						if (suppressAcknowledgment) {
							return null;
						}
					}
					try {
						return method.invoke(delegate, arguments);
					} catch (InvocationTargetException exception) {
						throw exception.getCause();
					}
				});
	}

	private static GetResponse pollForDelivery(Channel channel, String queue)
			throws IOException, InterruptedException {
		long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
		while (System.nanoTime() < deadline) {
			GetResponse delivery = channel.basicGet(queue, false);
			if (delivery != null) {
				return delivery;
			}
			Thread.sleep(20);
		}
		return null;
	}

	private static HttpServer startDownstreamServer() {
		try {
			HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
			server.createContext("/api/v1/orders", OrderCommitRedeliveryIntegrationTests::persistOrder);
			server.start();
			return server;
		} catch (IOException exception) {
			throw new IllegalStateException("Could not start downstream test server.", exception);
		}
	}

	private static void persistOrder(HttpExchange exchange) throws IOException {
		try (exchange) {
			byte[] body = exchange.getRequestBody().readAllBytes();
			Matcher matcher = ORDER_ID_PATTERN.matcher(new String(body, StandardCharsets.UTF_8));
			if (!matcher.find()) {
				throw new IOException("Downstream test order did not contain an orderId.");
			}
			boolean inserted = PERSISTED_ORDER_IDS.add(matcher.group(1));
			int call = DOWNSTREAM_CALLS.incrementAndGet();
			if (call == 1) {
				FIRST_ORDER_COMMITTED.countDown();
				try {
					if (!RELEASE_FIRST_RESPONSE.await(5, TimeUnit.SECONDS)) {
						throw new IOException("Timed out waiting to release the downstream response.");
					}
				} catch (InterruptedException exception) {
					Thread.currentThread().interrupt();
					throw new IOException("Downstream test response was interrupted.", exception);
				}
			}
			exchange.sendResponseHeaders(inserted ? 201 : 200, -1);
		}
	}

	private static String serviceUrl() {
		return "http://127.0.0.1:" + downstreamServer.getAddress().getPort();
	}
}
