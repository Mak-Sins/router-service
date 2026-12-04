package com.foodordering.routerservice;

import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import com.foodordering.routerservice.OrderDeliveryMetrics.FailureCategory;
import com.foodordering.routerservice.OrderDeliveryMetrics.Outcome;
import com.rabbitmq.client.Channel;
import io.micrometer.core.instrument.Timer;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.MessagePropertiesBuilder;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;
import org.springframework.web.client.ResourceAccessException;

@Component
public class OrderDeliveryListener {

	private static final String RETRY_COUNT_HEADER = "x-retry-count";
	private static final String FAILURE_REASON_HEADER = "x-failure-reason";

	private final OrderEnvelopeValidator validator;
	private final OrderServiceHttpClient orderServiceHttpClient;
	private final ConfirmedRabbitPublisher publisher;
	private final RouterProperties properties;
	private final OrderDeliveryMetrics metrics;

	public OrderDeliveryListener(
			OrderEnvelopeValidator validator,
			OrderServiceHttpClient orderServiceHttpClient,
			ConfirmedRabbitPublisher publisher,
			RouterProperties properties,
			OrderDeliveryMetrics metrics) {
		this.validator = validator;
		this.orderServiceHttpClient = orderServiceHttpClient;
		this.publisher = publisher;
		this.properties = properties;
		this.metrics = metrics;
	}

	@RabbitListener(queues = "${router.topology.input-queue}")
	public void receive(Message message, Channel channel) throws IOException {
		Map<String, Object> headers = message.getMessageProperties().getHeaders();
		RetryCount retryCount = retryCount(headers);
		if (!retryCount.valid()) {
			deadLetter(
					message,
					FailureCategory.INVALID_RETRY_COUNT,
					null,
					retryCount,
					channel);
			return;
		}

		OrderEnvelopeValidator.ValidationResult result = validator.validate(message.getBody());
		if (!result.isValid()) {
			deadLetter(
					message,
					failureCategory(result.failureReason()),
					null,
					retryCount,
					channel);
			return;
		}

		Timer.Sample attempt = metrics.startAttempt();
		OrderServiceHttpClient.Response response;
		try {
			response = orderServiceHttpClient.submit(result.orderType(), message.getBody());
		} catch (ResourceAccessException exception) {
			metrics.recordAttempt(attempt, result.orderType());
			retryOrDeadLetter(
					message,
					retryCount,
					null,
					result.orderType(),
					FailureCategory.DOWNSTREAM_UNAVAILABLE,
					channel);
			return;
		}
		metrics.recordAttempt(attempt, result.orderType());

		if (response.statusCode() == 200 || response.statusCode() == 201) {
			channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
			metrics.recordOutcome(result.orderType(), Outcome.SUCCESS, FailureCategory.NONE);
			return;
		}
		if (isTransientStatus(response.statusCode())) {
			String retryAfter = response.statusCode() == 429 ? response.retryAfter() : null;
			retryOrDeadLetter(
					message,
					retryCount,
					retryAfter,
					result.orderType(),
					FailureCategory.TRANSIENT_HTTP_STATUS,
					channel);
			return;
		}

		deadLetter(
				message,
				FailureCategory.NON_RETRYABLE_HTTP_STATUS,
				result.orderType(),
				retryCount,
				channel);
	}

	private void retryOrDeadLetter(
			Message message,
			RetryCount retryCount,
			String retryAfter,
			OrderEnvelopeValidator.OrderType orderType,
			FailureCategory failureCategory,
			Channel channel) throws IOException {
		Optional<RetryPolicy.RetryPlan> retryPlan = RetryPolicy.select(
				properties.retry(),
				properties.topology(),
				retryCount.value(),
				retryAfter,
				Instant.now());
		if (retryPlan.isEmpty()) {
			deadLetter(
					message,
					FailureCategory.RETRIES_EXHAUSTED,
					orderType,
					retryCount,
					channel);
			return;
		}

		RetryPolicy.RetryPlan plan = retryPlan.get();
		MessageProperties messageProperties =
				MessagePropertiesBuilder.fromClonedProperties(message.getMessageProperties()).build();
		messageProperties.setHeader(RETRY_COUNT_HEADER, plan.retryCount());
		publisher.publishRetryAndAcknowledge(
				new Message(message.getBody(), messageProperties),
				plan.retryQueue(),
				channel,
				message.getMessageProperties().getDeliveryTag());
		metrics.recordOutcome(orderType, Outcome.RETRY, failureCategory);
	}

	private void deadLetter(
			Message source,
			FailureCategory failureCategory,
			OrderEnvelopeValidator.OrderType orderType,
			RetryCount retryCount,
			Channel channel) throws IOException {
		MessageProperties messageProperties =
				MessagePropertiesBuilder.fromClonedProperties(source.getMessageProperties()).build();
		messageProperties.setHeader(FAILURE_REASON_HEADER, failureCategory.label());
		if (retryCount.value() != null) {
			messageProperties.setHeader(RETRY_COUNT_HEADER, retryCount.value());
		}
		publisher.publishDeadLetterAndAcknowledge(
				new Message(source.getBody(), messageProperties),
				channel,
				source.getMessageProperties().getDeliveryTag());
		metrics.recordOutcome(orderType, Outcome.DEAD_LETTER, failureCategory);
	}

	private static FailureCategory failureCategory(OrderEnvelopeValidator.FailureReason reason) {
		return switch (reason) {
			case INVALID_JSON -> FailureCategory.INVALID_JSON;
			case INVALID_ORDER -> FailureCategory.INVALID_ORDER;
			case INVALID_RETRY_COUNT -> FailureCategory.INVALID_RETRY_COUNT;
			case UNSUPPORTED_ORDER_TYPE -> FailureCategory.UNSUPPORTED_ORDER_TYPE;
			case UNSUPPORTED_SCHEMA_VERSION -> FailureCategory.UNSUPPORTED_SCHEMA_VERSION;
		};
	}

	private static boolean isTransientStatus(int statusCode) {
		return statusCode == 408 || statusCode == 429 || (statusCode >= 500 && statusCode <= 599);
	}

	private static RetryCount retryCount(Map<String, Object> headers) {
		if (!headers.containsKey(RETRY_COUNT_HEADER)) {
			return new RetryCount(true, 0);
		}
		Object value = headers.get(RETRY_COUNT_HEADER);
		if (!(value instanceof Byte || value instanceof Short
				|| value instanceof Integer || value instanceof Long)) {
			return new RetryCount(false, null);
		}
		long count = ((Number) value).longValue();
		if (count < 0 || count > Integer.MAX_VALUE) {
			return new RetryCount(false, null);
		}
		return new RetryCount(true, (int) count);
	}

	private record RetryCount(boolean valid, Integer value) {
	}
}
