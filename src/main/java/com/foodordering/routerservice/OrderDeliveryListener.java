package com.foodordering.routerservice;

import java.io.IOException;
import java.time.Instant;
import java.util.Map;
import java.util.Optional;

import com.rabbitmq.client.Channel;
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
	private static final String NON_RETRYABLE_HTTP_STATUS = "non_retryable_http_status";
	private static final String RETRIES_EXHAUSTED = "retries_exhausted";

	private final OrderEnvelopeValidator validator;
	private final OrderServiceHttpClient orderServiceHttpClient;
	private final ConfirmedRabbitPublisher publisher;
	private final RouterProperties properties;

	public OrderDeliveryListener(
			OrderEnvelopeValidator validator,
			OrderServiceHttpClient orderServiceHttpClient,
			ConfirmedRabbitPublisher publisher,
			RouterProperties properties) {
		this.validator = validator;
		this.orderServiceHttpClient = orderServiceHttpClient;
		this.publisher = publisher;
		this.properties = properties;
	}

	@RabbitListener(queues = "${router.topology.input-queue}")
	public void receive(Message message, Channel channel) throws IOException {
		Map<String, Object> headers = message.getMessageProperties().getHeaders();
		RetryCount retryCount = retryCount(headers);
		if (!retryCount.valid()) {
			deadLetter(
					message,
					OrderEnvelopeValidator.FailureReason.INVALID_RETRY_COUNT.headerValue(),
					retryCount,
					channel);
			return;
		}

		OrderEnvelopeValidator.ValidationResult result = validator.validate(message.getBody());
		if (!result.isValid()) {
			deadLetter(message, result.failureReason().headerValue(), retryCount, channel);
			return;
		}

		OrderServiceHttpClient.Response response;
		try {
			response = orderServiceHttpClient.submit(result.orderType(), message.getBody());
		} catch (ResourceAccessException exception) {
			retryOrDeadLetter(message, retryCount, null, channel);
			return;
		}

		if (response.statusCode() == 200 || response.statusCode() == 201) {
			channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
			return;
		}
		if (isTransientStatus(response.statusCode())) {
			String retryAfter = response.statusCode() == 429 ? response.retryAfter() : null;
			retryOrDeadLetter(message, retryCount, retryAfter, channel);
			return;
		}

		deadLetter(message, NON_RETRYABLE_HTTP_STATUS, retryCount, channel);
	}

	private void retryOrDeadLetter(
			Message message, RetryCount retryCount, String retryAfter, Channel channel) throws IOException {
		Optional<RetryPolicy.RetryPlan> retryPlan = RetryPolicy.select(
				properties.retry(),
				properties.topology(),
				retryCount.value(),
				retryAfter,
				Instant.now());
		if (retryPlan.isEmpty()) {
			deadLetter(message, RETRIES_EXHAUSTED, retryCount, channel);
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
	}

	private void deadLetter(
			Message source,
			String failureReason,
			RetryCount retryCount,
			Channel channel) throws IOException {
		MessageProperties messageProperties =
				MessagePropertiesBuilder.fromClonedProperties(source.getMessageProperties()).build();
		messageProperties.setHeader(FAILURE_REASON_HEADER, failureReason);
		if (retryCount.value() != null) {
			messageProperties.setHeader(RETRY_COUNT_HEADER, retryCount.value());
		}
		publisher.publishDeadLetterAndAcknowledge(
				new Message(source.getBody(), messageProperties),
				channel,
				source.getMessageProperties().getDeliveryTag());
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
