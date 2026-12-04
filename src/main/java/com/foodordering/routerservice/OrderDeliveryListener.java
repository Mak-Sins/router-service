package com.foodordering.routerservice;

import java.io.IOException;
import java.util.Map;

import com.rabbitmq.client.Channel;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.MessagePropertiesBuilder;
import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Component
public class OrderDeliveryListener {

	private static final String RETRY_COUNT_HEADER = "x-retry-count";
	private static final String FAILURE_REASON_HEADER = "x-failure-reason";

	private final OrderEnvelopeValidator validator;
	private final OrderServiceHttpClient orderServiceHttpClient;
	private final ConfirmedRabbitPublisher publisher;

	public OrderDeliveryListener(
			OrderEnvelopeValidator validator,
			OrderServiceHttpClient orderServiceHttpClient,
			ConfirmedRabbitPublisher publisher) {
		this.validator = validator;
		this.orderServiceHttpClient = orderServiceHttpClient;
		this.publisher = publisher;
	}

	@RabbitListener(queues = "${router.topology.input-queue}")
	public void receive(Message message, Channel channel) throws IOException {
		Map<String, Object> headers = message.getMessageProperties().getHeaders();
		RetryCount retryCount = retryCount(headers);
		if (!retryCount.valid()) {
			deadLetter(message, OrderEnvelopeValidator.FailureReason.INVALID_RETRY_COUNT, retryCount, channel);
			return;
		}

		OrderEnvelopeValidator.ValidationResult result = validator.validate(message.getBody());
		if (!result.isValid()) {
			deadLetter(message, result.failureReason(), retryCount, channel);
			return;
		}

		int responseStatus = orderServiceHttpClient.submit(result.orderType(), message.getBody());
		if (responseStatus != 200 && responseStatus != 201) {
			throw new OrderServiceResponseException(responseStatus);
		}
		channel.basicAck(message.getMessageProperties().getDeliveryTag(), false);
	}

	private void deadLetter(
			Message source,
			OrderEnvelopeValidator.FailureReason failureReason,
			RetryCount retryCount,
			Channel channel) throws IOException {
		MessageProperties messageProperties =
				MessagePropertiesBuilder.fromClonedProperties(source.getMessageProperties()).build();
		messageProperties.setHeader(FAILURE_REASON_HEADER, failureReason.headerValue());
		if (retryCount.value() != null) {
			messageProperties.setHeader(RETRY_COUNT_HEADER, retryCount.value());
		}
		publisher.publishDeadLetterAndAcknowledge(
				new Message(source.getBody(), messageProperties),
				channel,
				source.getMessageProperties().getDeliveryTag());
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

	static class OrderServiceResponseException extends RuntimeException {

		OrderServiceResponseException(int status) {
			super("Order Service returned unexpected HTTP status " + status + ".");
		}
	}
}
