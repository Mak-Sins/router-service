package com.foodordering.routerservice;

import java.io.IOException;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.rabbitmq.client.Channel;
import org.springframework.amqp.core.Message;
import org.springframework.amqp.core.MessageDeliveryMode;
import org.springframework.amqp.core.MessageProperties;
import org.springframework.amqp.core.MessagePropertiesBuilder;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.stereotype.Component;

@Component
public class ConfirmedRabbitPublisher {

	private final RabbitTemplate rabbitTemplate;
	private final RouterProperties properties;

	public ConfirmedRabbitPublisher(RabbitTemplate rabbitTemplate, RouterProperties properties) {
		this.rabbitTemplate = rabbitTemplate;
		this.properties = properties;
	}

	public void publishRetryAndAcknowledge(
			Message source, String retryQueue, Channel sourceChannel, long deliveryTag) throws IOException {
		if (!properties.topology().retryQueues().contains(retryQueue)) {
			throw new IllegalArgumentException("Retry queue is not configured: " + retryQueue);
		}
		publishAndAcknowledge(
				source,
				properties.topology().retryExchange(),
				retryQueue,
				sourceChannel,
				deliveryTag);
	}

	public void publishDeadLetterAndAcknowledge(
			Message source, Channel sourceChannel, long deliveryTag) throws IOException {
		publishAndAcknowledge(
				source,
				properties.topology().deadLetterExchange(),
				properties.topology().deadLetterRoutingKey(),
				sourceChannel,
				deliveryTag);
	}

	private void publishAndAcknowledge(
			Message source,
			String exchange,
			String routingKey,
			Channel sourceChannel,
			long deliveryTag) throws IOException {
		CorrelationData correlationData = new CorrelationData(UUID.randomUUID().toString());
		rabbitTemplate.send(exchange, routingKey, persistentCopy(source), correlationData);

		CorrelationData.Confirm confirm;
		try {
			confirm = correlationData.getFuture().get(
					properties.rabbitmq().publisherConfirmTimeout().toMillis(),
					TimeUnit.MILLISECONDS);
		} catch (InterruptedException exception) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("Interrupted while waiting for RabbitMQ publisher confirm.", exception);
		} catch (TimeoutException exception) {
			throw new IllegalStateException("Timed out waiting for RabbitMQ publisher confirm.", exception);
		} catch (Exception exception) {
			throw new IllegalStateException("RabbitMQ publisher confirm failed.", exception);
		}

		if (!confirm.isAck()) {
			throw new IllegalStateException("RabbitMQ negatively acknowledged the publication.");
		}
		if (correlationData.getReturned() != null) {
			throw new IllegalStateException("RabbitMQ returned the publication as unroutable.");
		}

		sourceChannel.basicAck(deliveryTag, false);
	}

	private static Message persistentCopy(Message source) {
		MessageProperties properties =
				MessagePropertiesBuilder.fromClonedProperties(source.getMessageProperties()).build();
		properties.setDeliveryMode(MessageDeliveryMode.PERSISTENT);
		return new Message(source.getBody(), properties);
	}
}
