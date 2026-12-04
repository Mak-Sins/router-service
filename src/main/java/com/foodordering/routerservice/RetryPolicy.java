package com.foodordering.routerservice;

import java.math.BigInteger;
import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Optional;

public final class RetryPolicy {

	private RetryPolicy() {
	}

	public static Optional<RetryPlan> select(
			RouterProperties.Retry retry,
			RouterProperties.Topology topology,
			int currentRetryCount,
			String retryAfterHeader,
			Instant now) {
		if (currentRetryCount >= retry.maxRetries()) {
			return Optional.empty();
		}
		int nextRetryCount = currentRetryCount + 1;

		List<Duration> delayTiers = retry.delayTiers();
		int defaultTierIndex = nextRetryCount - 1;
		Duration defaultDelay = delayTiers.get(defaultTierIndex);
		Duration requestedDelay = parseRetryAfter(retryAfterHeader, now, retry.retryAfterMax())
				.filter(delay -> delay.compareTo(defaultDelay) > 0)
				.orElse(defaultDelay);

		int selectedTierIndex = defaultTierIndex;
		if (requestedDelay.compareTo(defaultDelay) > 0) {
			Duration boundedDelay = requestedDelay.compareTo(retry.retryAfterMax()) > 0
					? retry.retryAfterMax()
					: requestedDelay;
			selectedTierIndex = selectTier(delayTiers, defaultTierIndex, boundedDelay, retry.retryAfterMax());
		}

		return Optional.of(new RetryPlan(
				topology.retryQueues().get(selectedTierIndex),
				nextRetryCount,
				delayTiers.get(selectedTierIndex)));
	}

	private static int selectTier(
			List<Duration> delayTiers,
			int firstAvailableIndex,
			Duration requestedDelay,
			Duration maximumDelay) {
		for (int index = firstAvailableIndex; index < delayTiers.size(); index++) {
			Duration tier = delayTiers.get(index);
			if (tier.compareTo(requestedDelay) >= 0 && tier.compareTo(maximumDelay) <= 0) {
				return index;
			}
		}

		for (int index = delayTiers.size() - 1; index >= firstAvailableIndex; index--) {
			if (delayTiers.get(index).compareTo(maximumDelay) <= 0) {
				return index;
			}
		}
		return firstAvailableIndex;
	}

	private static Optional<Duration> parseRetryAfter(String value, Instant now, Duration maximumDelay) {
		if (value == null || value.isBlank()) {
			return Optional.empty();
		}

		String trimmedValue = value.trim();
		if (trimmedValue.matches("[0-9]+")) {
			BigInteger seconds = new BigInteger(trimmedValue);
			BigInteger maxSeconds = BigInteger.valueOf(maximumDelay.getSeconds());
			if (seconds.compareTo(maxSeconds) > 0) {
				return Optional.of(maximumDelay);
			}
			return Optional.of(Duration.ofSeconds(seconds.longValue()));
		}

		try {
			Instant retryAt = ZonedDateTime.parse(
					trimmedValue, DateTimeFormatter.RFC_1123_DATE_TIME).toInstant();
			Duration delay = Duration.between(now, retryAt);
			if (delay.isNegative()) {
				return Optional.of(Duration.ZERO);
			}
			return Optional.of(delay.compareTo(maximumDelay) > 0 ? maximumDelay : delay);
		} catch (DateTimeParseException exception) {
			return Optional.empty();
		}
	}

	public record RetryPlan(String retryQueue, int retryCount, Duration delay) {
	}
}
