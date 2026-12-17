package com.foodordering.routerservice;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import com.rabbitmq.client.Channel;
import com.rabbitmq.client.GetResponse;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageListenerContainer;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.rabbit.connection.Connection;
import org.springframework.amqp.rabbit.connection.ConnectionFactory;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.amqp.rabbit.listener.RabbitListenerEndpointRegistry;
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
@SpringBootTest
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class OrderRoutingIntegrationTests {

	private static final String RABBITMQ_USER = "router-test";
	private static final String RABBITMQ_PASSWORD = "router-test";
	private static final Map<String, Object> DIAGNOSTIC_HEADERS = Map.of(
			"trace-id", "trace-test",
			"x-correlation-id", "correlation-test");
	private static final String VALID_DELIVERY_ADDRESS =
			"{\"city\":\"Beograd\",\"streetName\":\"Nigrutinova\",\"houseNumber\":10}";
	private static final Path PLATFORM_CONTRACTS = platformContractsPath();
	private static final HttpServer downstreamServer = startDownstreamServer();
	private static final AtomicInteger onlineStatus = new AtomicInteger(201);
	private static final AtomicInteger inStoreStatus = new AtomicInteger(201);
	private static final AtomicInteger onlineDelayMillis = new AtomicInteger();
	private static final AtomicInteger onlineCalls = new AtomicInteger();
	private static final AtomicInteger inStoreCalls = new AtomicInteger();
	private static final AtomicReference<String> onlineRetryAfter = new AtomicReference<>();
	private static final AtomicReference<byte[]> onlineBody = new AtomicReference<>();
	private static final AtomicReference<byte[]> inStoreBody = new AtomicReference<>();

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
	private RabbitListenerEndpointRegistry listenerRegistry;

	@Autowired
	private RouterProperties properties;

	@Autowired
	private MeterRegistry meterRegistry;

	@DynamicPropertySource
	static void configureServices(DynamicPropertyRegistry registry) {
		registry.add("RABBITMQ_HOST", rabbit::getHost);
		registry.add("RABBITMQ_PORT", rabbit::getFirstMappedPort);
		registry.add("RABBITMQ_USER", () -> RABBITMQ_USER);
		registry.add("RABBITMQ_PASSWORD", () -> RABBITMQ_PASSWORD);
		registry.add("ONLINE_ORDER_SERVICE_URL", () -> serviceUrl("online"));
		registry.add("IN_STORE_ORDER_SERVICE_URL", () -> serviceUrl("in-store"));
		registry.add("ROUTER_HTTP_RESPONSE_TIMEOUT", () -> "250ms");
		registry.add("ROUTER_RETRY_DELAY_TIERS", () -> "3s,4s,5s,6s,7s");
		registry.add("ROUTER_RETRY_AFTER_MAX", () -> "7s");
	}

	@BeforeAll
	static void requirePlatformContractFiles() {
		if (!Files.isRegularFile(PLATFORM_CONTRACTS.resolve("order-v1.schema.json"))
				|| !Files.isDirectory(PLATFORM_CONTRACTS.resolve("fixtures/valid"))
				|| !Files.isDirectory(PLATFORM_CONTRACTS.resolve("fixtures/invalid"))) {
			throw new IllegalStateException("Platform contract files were not found in " + PLATFORM_CONTRACTS
					+ "; set FOOD_ORDERING_PLATFORM_DIR to the food-ordering-platform checkout.");
		}
	}

	@AfterAll
	static void stopDownstreamServer() {
		downstreamServer.stop(0);
	}

	@BeforeEach
	void resetQueuesAndDownstream() {
		listenerRegistry.getListenerContainers().forEach(container -> container.stop());
		RouterProperties.Topology topology = properties.topology();
		rabbitAdmin.purgeQueue(topology.inputQueue(), false);
		topology.retryQueues().forEach(queue -> rabbitAdmin.purgeQueue(queue, false));
		rabbitAdmin.purgeQueue(topology.deadLetterQueue(), false);
		onlineStatus.set(201);
		inStoreStatus.set(201);
		onlineDelayMillis.set(0);
		onlineCalls.set(0);
		inStoreCalls.set(0);
		onlineRetryAfter.set(null);
		onlineBody.set(null);
		inStoreBody.set(null);
		listenerRegistry.getListenerContainers().forEach(container -> container.start());
	}

	@Test
	void routesValidOnlineAndInStoreFixturesUnchangedToOnlyTheirMatchingService() throws Exception {
		byte[] onlineOrder = readFixture("fixtures/valid/online-order.json");
		onlineStatus.set(201);
		publishOrder(onlineOrder);

		await(() -> onlineCalls.get() == 1);
		assertThat(onlineBody.get()).containsExactly(onlineOrder);
		assertThat(inStoreCalls).hasValue(0);

		byte[] inStoreOrder = readFixture("fixtures/valid/in-store-order.json");
		inStoreStatus.set(200);
		publishOrder(inStoreOrder);

		await(() -> inStoreCalls.get() == 1);
		assertThat(inStoreBody.get()).containsExactly(inStoreOrder);
		assertThat(onlineCalls).hasValue(1);
		assertNoDeadLettersOrRetries();
	}

	@Test
	void routesValidV2OrdersUnchangedToOnlyTheirMatchingService() throws Exception {
		byte[] onlineDelivery = order(
				2, "33333333-3333-4333-8333-333333333333", "ONLINE", "DELIVERY",
				VALID_DELIVERY_ADDRESS);
		publishOrder(onlineDelivery);

		await(() -> onlineCalls.get() == 1);
		assertThat(onlineBody.get()).containsExactly(onlineDelivery);
		assertThat(inStoreCalls).hasValue(0);

		byte[] inStoreDelivery = order(
				2, "44444444-4444-4444-8444-444444444444", "IN_STORE", "DELIVERY",
				VALID_DELIVERY_ADDRESS);
		publishOrder(inStoreDelivery);

		await(() -> inStoreCalls.get() == 1);
		assertThat(inStoreBody.get()).containsExactly(inStoreDelivery);
		assertThat(onlineCalls).hasValue(1);

		byte[] inStorePickup = order(
				2, "55555555-5555-4555-8555-555555555555", "IN_STORE", "PICKUP", null);
		publishOrder(inStorePickup);

		await(() -> inStoreCalls.get() == 2);
		assertThat(inStoreBody.get()).containsExactly(inStorePickup);
		assertThat(onlineCalls).hasValue(1);
		assertNoDeadLettersOrRetries();
	}

	@Test
	void deadLettersInvalidV2AndV3OrdersWithoutHttpCallsOrRetries() throws Exception {
		List<byte[]> invalidV2Orders = List.of(
				order(2, "66666666-6666-4666-8666-666666666666", "ONLINE", "PICKUP",
						VALID_DELIVERY_ADDRESS),
				order(2, "77777777-7777-4777-8777-777777777777", "ONLINE", "DELIVERY", null),
				order(2, "88888888-8888-4888-8888-888888888888", "IN_STORE", "DELIVERY",
						"{\"city\":\"Unsupported\",\"streetName\":\"Nigrutinova\",\"houseNumber\":10}"),
				order(2, "99999999-9999-4999-8999-999999999999", "IN_STORE", "CURBSIDE",
						VALID_DELIVERY_ADDRESS));

		for (byte[] invalidOrder : invalidV2Orders) {
			publishOrder(invalidOrder, null, DIAGNOSTIC_HEADERS);
			GetResponse deadLetter = awaitDeadLetter();

			assertThat(deadLetter.getBody()).containsExactly(invalidOrder);
			assertThat(header(deadLetter, "x-retry-count")).isEqualTo("0");
			assertThat(header(deadLetter, "x-failure-reason")).isEqualTo("invalid_order");
			assertDiagnosticHeadersPreserved(deadLetter);
			assertThat(onlineCalls).hasValue(0);
			assertThat(inStoreCalls).hasValue(0);
			assertNoRetryMessages();
		}

		byte[] v3Order = order(
				3, "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", "ONLINE", "DELIVERY",
				VALID_DELIVERY_ADDRESS);
		publishOrder(v3Order, null, DIAGNOSTIC_HEADERS);
		GetResponse v3DeadLetter = awaitDeadLetter();

		assertThat(v3DeadLetter.getBody()).containsExactly(v3Order);
		assertThat(header(v3DeadLetter, "x-retry-count")).isEqualTo("0");
		assertThat(header(v3DeadLetter, "x-failure-reason")).isEqualTo("unsupported_schema_version");
		assertDiagnosticHeadersPreserved(v3DeadLetter);
		assertThat(onlineCalls).hasValue(0);
		assertThat(inStoreCalls).hasValue(0);
		assertNoRetryMessages();
	}

	@Test
	void recordsConfirmedSuccessRetryAndDeadLetterOutcomes() throws Exception {
		byte[] order = readFixture("fixtures/valid/online-order.json");
		double successBefore = deliveryOutcome(
				"success", OrderDeliveryMetrics.FailureCategory.NONE);
		double retryBefore = deliveryOutcome(
				"retry", OrderDeliveryMetrics.FailureCategory.TRANSIENT_HTTP_STATUS);
		double deadLetterBefore = deliveryOutcome(
				"dead_letter", OrderDeliveryMetrics.FailureCategory.NON_RETRYABLE_HTTP_STATUS);
		long attemptsBefore = deliveryAttemptCount();

		publishOrder(order);
		await(() -> onlineCalls.get() == 1);
		await(() -> deliveryOutcome(
				"success", OrderDeliveryMetrics.FailureCategory.NONE) == successBefore + 1);

		onlineStatus.set(503);
		publishOrder(order);
		GetResponse retry = awaitRetry(0);
		assertThat(retry.getBody()).containsExactly(order);
		await(() -> deliveryOutcome(
				"retry", OrderDeliveryMetrics.FailureCategory.TRANSIENT_HTTP_STATUS) == retryBefore + 1);

		onlineStatus.set(400);
		publishOrder(order);
		GetResponse deadLetter = awaitDeadLetter();
		assertThat(deadLetter.getBody()).containsExactly(order);
		await(() -> deliveryOutcome(
				"dead_letter",
				OrderDeliveryMetrics.FailureCategory.NON_RETRYABLE_HTTP_STATUS) == deadLetterBefore + 1);
		await(() -> deliveryAttemptCount() == attemptsBefore + 3);
	}

	@Test
	void deadLettersEveryInvalidPlatformFixtureWithoutHttpCallsOrRetries() throws Exception {
		List<Path> fixtures;
		try (Stream<Path> paths = Files.list(PLATFORM_CONTRACTS.resolve("fixtures/invalid"))) {
			fixtures = paths.filter(path -> path.getFileName().toString().endsWith(".json"))
					.sorted(Comparator.naturalOrder())
					.toList();
		}
		if (fixtures.isEmpty()) {
			throw new IllegalStateException("No invalid platform contract fixtures were found in "
					+ PLATFORM_CONTRACTS.resolve("fixtures/invalid"));
		}

		for (Path fixture : fixtures) {
			byte[] body = Files.readAllBytes(fixture);
			publishOrder(body, null, DIAGNOSTIC_HEADERS);
			GetResponse deadLetter = awaitDeadLetter();

			assertThat(deadLetter.getBody()).containsExactly(body);
			assertThat(header(deadLetter, "x-retry-count")).isEqualTo("0");
			assertThat(header(deadLetter, "x-failure-reason"))
					.isEqualTo(expectedFailureReason(fixture.getFileName().toString()));
			assertDiagnosticHeadersPreserved(deadLetter);
			assertThat(onlineCalls).hasValue(0);
			assertThat(inStoreCalls).hasValue(0);
			assertNoRetryMessages();
		}
	}

	@Test
	void deadLettersMalformedJsonWithoutHttpCallsOrRetries() throws Exception {
		byte[] malformedJson = "{\"schemaVersion\":".getBytes(StandardCharsets.UTF_8);
		publishOrder(malformedJson, null, DIAGNOSTIC_HEADERS);

		GetResponse deadLetter = awaitDeadLetter();

		assertThat(deadLetter.getBody()).containsExactly(malformedJson);
		assertThat(header(deadLetter, "x-failure-reason")).isEqualTo("invalid_json");
		assertThat(header(deadLetter, "x-retry-count")).isEqualTo("0");
		assertDiagnosticHeadersPreserved(deadLetter);
		assertThat(onlineCalls).hasValue(0);
		assertThat(inStoreCalls).hasValue(0);
		assertNoRetryMessages();
	}

	@Test
	void deadLettersInvalidRetryMetadataAndPreservesItsOriginalValue() throws Exception {
		byte[] validOrder = readFixture("fixtures/valid/online-order.json");
		publishOrder(validOrder, -1, DIAGNOSTIC_HEADERS);

		GetResponse deadLetter = awaitDeadLetter();

		assertThat(deadLetter.getBody()).containsExactly(validOrder);
		assertThat(header(deadLetter, "x-failure-reason")).isEqualTo("invalid_retry_count");
		assertThat(header(deadLetter, "x-retry-count")).isEqualTo("-1");
		assertDiagnosticHeadersPreserved(deadLetter);
		assertThat(onlineCalls).hasValue(0);
		assertThat(inStoreCalls).hasValue(0);
		assertNoRetryMessages();
	}

	@Test
	void retries408429AndServerErrorsThroughTheConfiguredRetryPath() throws Exception {
		byte[] order = readFixture("fixtures/valid/online-order.json");
		int expectedCalls = 0;
		for (int status : List.of(408, 429, 500, 503)) {
			onlineStatus.set(status);
			publishOrder(order);

			GetResponse retry = awaitRetry(0);

			assertThat(retry.getBody()).containsExactly(order);
			assertThat(header(retry, "x-retry-count")).isEqualTo("1");
			assertThat(onlineCalls).hasValue(++expectedCalls);
			assertThat(inStoreCalls).hasValue(0);
			onlineStatus.set(201);
		}
		assertThat(pollQueueMessageCount(properties.topology().deadLetterQueue())).isZero();
	}

	@Test
	void usesRetryAfterToRoundUpToTheNextConfiguredTier() throws Exception {
		onlineStatus.set(429);
		onlineRetryAfter.set("6");
		publishOrder(readFixture("fixtures/valid/online-order.json"));

		GetResponse retry = awaitRetry(3);

		assertThat(header(retry, "x-retry-count")).isEqualTo("1");
		assertThat(onlineCalls).hasValue(1);
	}

	@Test
	void retriesAConfiguredDownstreamResponseTimeout() throws Exception {
		onlineDelayMillis.set(700);
		publishOrder(readFixture("fixtures/valid/online-order.json"));

		GetResponse retry = awaitRetry(0);

		assertThat(header(retry, "x-retry-count")).isEqualTo("1");
		assertThat(onlineCalls).hasValue(1);
	}

	@Test
	void deadLettersNonRetryableResponsesWithoutPublishingARetry() throws Exception {
		onlineStatus.set(400);
		byte[] order = readFixture("fixtures/valid/online-order.json");
		publishOrder(order, null, DIAGNOSTIC_HEADERS);

		GetResponse deadLetter = awaitDeadLetter();

		assertThat(deadLetter.getBody()).containsExactly(order);
		assertThat(header(deadLetter, "x-failure-reason")).isEqualTo("non_retryable_http_status");
		assertThat(header(deadLetter, "x-retry-count")).isEqualTo("0");
		assertDiagnosticHeadersPreserved(deadLetter);
		assertThat(onlineCalls).hasValue(1);
		assertNoRetryMessages();
	}

	@Test
	void deadLettersAfterTheConfiguredNumberOfRetries() throws Exception {
		onlineStatus.set(503);
		byte[] order = readFixture("fixtures/valid/online-order.json");
		publishOrder(order, null, DIAGNOSTIC_HEADERS);

		GetResponse deadLetter = awaitDeadLetter();

		assertThat(deadLetter.getBody()).containsExactly(order);
		assertThat(header(deadLetter, "x-failure-reason")).isEqualTo("retries_exhausted");
		assertThat(header(deadLetter, "x-retry-count")).isEqualTo("3");
		assertDiagnosticHeadersPreserved(deadLetter);
		assertThat(onlineCalls).hasValue(4);
		assertNoRetryMessages();
	}

	@Test
	void incrementsRetryCountWhenPublishingTheNextApplicationRetry() throws Exception {
		onlineStatus.set(503);
		publishOrder(readFixture("fixtures/valid/online-order.json"), 1);

		GetResponse retry = awaitRetry(1);

		assertThat(header(retry, "x-retry-count")).isEqualTo("2");
		assertThat(onlineCalls).hasValue(1);
	}

	private void publishOrder(byte[] body) {
		publishOrder(body, null);
	}

	private static byte[] order(
			int schemaVersion,
			String orderId,
			String orderType,
			String fulfillmentType,
			String deliveryAddress) {
		String deliveryAddressField = deliveryAddress == null
				? ""
				: ",\"deliveryAddress\":" + deliveryAddress;
		String body = """
				{"schemaVersion":%d,"orderId":"%s","orderType":"%s",
				"submittedAt":"2026-12-02T10:00:00Z",
				"items":[{"productId":"burger","quantity":2}],
				"fulfillmentType":"%s"%s}
				""".formatted(schemaVersion, orderId, orderType, fulfillmentType, deliveryAddressField);
		return body.getBytes(StandardCharsets.UTF_8);
	}

	private void publishOrder(byte[] body, Object retryCount) {
		publishOrder(body, retryCount, Map.of());
	}

	private void publishOrder(byte[] body, Object retryCount, Map<String, Object> headers) {
		MessageProperties messageProperties = new MessageProperties();
		messageProperties.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
		messageProperties.setContentType(MessageProperties.CONTENT_TYPE_JSON);
		headers.forEach(messageProperties::setHeader);
		if (retryCount != null) {
			messageProperties.setHeader("x-retry-count", retryCount);
		}
		rabbitTemplate.send(
				properties.topology().inputExchange(),
				properties.topology().inputRoutingKey(),
				new Message(body, messageProperties));
	}

	private double deliveryOutcome(String outcome, OrderDeliveryMetrics.FailureCategory failureCategory) {
		Counter counter = meterRegistry.find(OrderDeliveryMetrics.DELIVERY_COUNTER)
				.tags(
						"order_type", "online",
						"outcome", outcome,
						"failure_category", failureCategory.label())
				.counter();
		return counter == null ? 0 : counter.count();
	}

	private long deliveryAttemptCount() {
		Timer timer = meterRegistry.find(OrderDeliveryMetrics.DELIVERY_DURATION)
				.tag("order_type", "online")
				.timer();
		return timer == null ? 0 : timer.count();
	}

	private static void assertDiagnosticHeadersPreserved(GetResponse message) {
		assertThat(header(message, "trace-id")).isEqualTo("trace-test");
		assertThat(header(message, "x-correlation-id")).isEqualTo("correlation-test");
	}

	private GetResponse awaitDeadLetter() throws Exception {
		try (Connection connection = connectionFactory.createConnection();
				Channel channel = connection.createChannel(false)) {
			GetResponse message = pollForMessage(channel, properties.topology().deadLetterQueue());
			assertThat(message).as("Expected the invalid order to be dead-lettered").isNotNull();
			channel.basicAck(message.getEnvelope().getDeliveryTag(), false);
			return message;
		}
	}

	private GetResponse awaitRetry(int tierIndex) throws Exception {
		try (Connection connection = connectionFactory.createConnection();
				Channel channel = connection.createChannel(false)) {
			String queue = properties.topology().retryQueues().get(tierIndex);
			GetResponse message = pollForMessage(channel, queue);
			assertThat(message).as("Expected retry publication in queue %s", queue).isNotNull();
			channel.basicAck(message.getEnvelope().getDeliveryTag(), false);
			return message;
		}
	}

	private void assertNoDeadLettersOrRetries() throws Exception {
		assertThat(pollQueueMessageCount(properties.topology().deadLetterQueue())).isZero();
		assertNoRetryMessages();
	}

	private void assertNoRetryMessages() throws Exception {
		for (String queue : properties.topology().retryQueues()) {
			assertThat(pollQueueMessageCount(queue)).as("Retry queue %s should remain empty", queue).isZero();
		}
	}

	private long pollQueueMessageCount(String queue) throws Exception {
		try (Connection connection = connectionFactory.createConnection();
				Channel channel = connection.createChannel(false)) {
			return channel.messageCount(queue);
		}
	}

	private static GetResponse pollForMessage(Channel channel, String queue)
			throws IOException, InterruptedException {
		long deadline = System.nanoTime() + 15_000_000_000L;
		while (System.nanoTime() < deadline) {
			GetResponse message = channel.basicGet(queue, false);
			if (message != null) {
				return message;
			}
			Thread.sleep(25);
		}
		return null;
	}

	private static String header(GetResponse message, String name) {
		Map<String, Object> headers = message.getProps().getHeaders();
		Object value = headers == null ? null : headers.get(name);
		return value == null ? null : value.toString();
	}

	private static String expectedFailureReason(String fixtureName) {
		if ("unsupported-order-type.json".equals(fixtureName)) {
			return "unsupported_order_type";
		}
		return "invalid_order";
	}

	private static byte[] readFixture(String relativePath) throws IOException {
		return Files.readAllBytes(PLATFORM_CONTRACTS.resolve(relativePath));
	}

	private static Path platformContractsPath() {
		String platformDir = System.getenv().getOrDefault("FOOD_ORDERING_PLATFORM_DIR", "../food-ordering-platform");
		return Path.of(platformDir).toAbsolutePath().normalize().resolve("contracts");
	}

	private static String serviceUrl(String path) {
		return "http://127.0.0.1:" + downstreamServer.getAddress().getPort() + "/" + path;
	}

	private static HttpServer startDownstreamServer() {
		try {
			HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
			server.createContext("/online/api/v1/orders", exchange ->
					respond(exchange, onlineStatus, onlineCalls, onlineBody));
			server.createContext("/in-store/api/v1/orders", exchange ->
					respond(exchange, inStoreStatus, inStoreCalls, inStoreBody));
			server.start();
			return server;
		} catch (IOException exception) {
			throw new IllegalStateException("Could not start downstream test server.", exception);
		}
	}

	private static void respond(
			HttpExchange exchange,
			AtomicInteger status,
			AtomicInteger calls,
			AtomicReference<byte[]> body) throws IOException {
		try (exchange) {
			body.set(exchange.getRequestBody().readAllBytes());
			calls.incrementAndGet();
			int responseStatus = status.get();
			int delayMillis = exchange.getRequestURI().getPath().startsWith("/online/")
					? onlineDelayMillis.get()
					: 0;
			String retryAfter = exchange.getRequestURI().getPath().startsWith("/online/")
					? onlineRetryAfter.get()
					: null;
			if (retryAfter != null) {
				exchange.getResponseHeaders().set("Retry-After", retryAfter);
			}
			if (delayMillis > 0) {
				try {
					Thread.sleep(delayMillis);
				} catch (InterruptedException exception) {
					Thread.currentThread().interrupt();
					throw new IOException("Downstream test response was interrupted.", exception);
				}
			}
			try {
				exchange.sendResponseHeaders(responseStatus, -1);
			} catch (IOException exception) {
				if (delayMillis == 0) {
					throw exception;
				}
			}
		}
	}

	private static void await(CheckedCondition condition) throws Exception {
		long deadline = System.nanoTime() + 5_000_000_000L;
		while (System.nanoTime() < deadline) {
			if (condition.isTrue()) {
				return;
			}
			Thread.sleep(25);
		}
		assertThat(condition.isTrue()).as("Expected downstream routing to complete").isTrue();
	}

	@FunctionalInterface
	private interface CheckedCondition {
		boolean isTrue() throws Exception;
	}
}
