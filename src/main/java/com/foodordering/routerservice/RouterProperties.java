package com.foodordering.routerservice;

import java.net.URI;
import java.time.Duration;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import jakarta.validation.Valid;
import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@ConfigurationProperties(prefix = "router")
@Validated
public record RouterProperties(
		@Valid @NotNull Rabbit rabbitmq,
		@NotNull URI onlineOrderServiceUrl,
		@NotNull URI inStoreOrderServiceUrl,
		@Valid @NotNull Http http,
		@Valid @NotNull Retry retry,
		@Valid @NotNull Topology topology) {

	@AssertTrue(message = "Order Service URLs must be absolute HTTP or HTTPS URLs with a host.")
	public boolean isDestinationUrlsValid() {
		return isHttpUrl(onlineOrderServiceUrl) && isHttpUrl(inStoreOrderServiceUrl);
	}

	@AssertTrue(message = "Retry queue count must match the configured delay tier count.")
	public boolean isRetryTopologyAligned() {
		return retry == null
				|| topology == null
				|| retry.delayTiers() == null
				|| topology.retryQueues() == null
				|| retry.delayTiers().size() == topology.retryQueues().size();
	}

	private static boolean isHttpUrl(URI uri) {
		if (uri == null || !uri.isAbsolute() || uri.getHost() == null) {
			return false;
		}
		return "http".equalsIgnoreCase(uri.getScheme())
				|| "https".equalsIgnoreCase(uri.getScheme());
	}

	public record Rabbit(
			@NotBlank String host,
			@Min(1) @Max(65535) int port,
			@NotBlank String username,
			@NotBlank String password,
			@NotNull Duration connectionTimeout,
			@NotNull Duration publisherConfirmTimeout) {

		@AssertTrue(message = "RabbitMQ connection timeout must be positive.")
		public boolean isConnectionTimeoutPositive() {
			return connectionTimeout == null
					|| (!connectionTimeout.isNegative() && !connectionTimeout.isZero());
		}

		@AssertTrue(message = "RabbitMQ publisher confirm timeout must be positive.")
		public boolean isPublisherConfirmTimeoutPositive() {
			return publisherConfirmTimeout == null
					|| (!publisherConfirmTimeout.isNegative() && !publisherConfirmTimeout.isZero());
		}
	}

	public record Http(
			@NotNull Duration connectTimeout,
			@NotNull Duration responseTimeout) {

		@AssertTrue(message = "HTTP connect and response timeouts must be positive.")
		public boolean isTimeoutsPositive() {
			return isPositive(connectTimeout) && isPositive(responseTimeout);
		}
	}

	public record Retry(
			@Min(0) int maxRetries,
			@NotEmpty List<@NotNull Duration> delayTiers,
			@NotNull Duration retryAfterMax) {

		@AssertTrue(message = "Retry delay tiers must be positive, strictly increasing, and cover maxRetries.")
		public boolean isRetryScheduleValid() {
			if (delayTiers == null || delayTiers.isEmpty() || maxRetries > delayTiers.size()) {
				return false;
			}
			Duration previous = null;
			for (Duration delay : delayTiers) {
				if (!isPositive(delay) || (previous != null && delay.compareTo(previous) <= 0)) {
					return false;
				}
				previous = delay;
			}
			return isPositive(retryAfterMax)
					&& retryAfterMax.compareTo(delayTiers.get(delayTiers.size() - 1)) <= 0;
		}
	}

	public record Topology(
			@NotBlank String inputExchange,
			@NotBlank String inputRoutingKey,
			@NotBlank String inputQueue,
			@NotBlank String retryExchange,
			@NotEmpty List<@NotBlank String> retryQueues,
			@NotBlank String deadLetterExchange,
			@NotBlank String deadLetterRoutingKey,
			@NotBlank String deadLetterQueue) {

		@AssertTrue(message = "Input, retry, and dead-letter queue names must be distinct.")
		public boolean areQueueNamesUnique() {
			if (retryQueues == null) {
				return false;
			}
			Set<String> queueNames = new HashSet<>(retryQueues);
			queueNames.add(inputQueue);
			queueNames.add(deadLetterQueue);
			return queueNames.size() == retryQueues.size() + 2;
		}
	}

	private static boolean isPositive(Duration value) {
		return value != null && !value.isNegative() && !value.isZero();
	}
}
