package com.foodordering.routerservice;

import static org.assertj.core.api.Assertions.assertThat;

import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Optional;

import org.junit.jupiter.api.Test;

class RetryPolicyTests {

	private static final Instant NOW = Instant.parse("2026-12-04T10:00:00Z");
	private static final List<Duration> DEFAULT_DELAYS = List.of(
			Duration.ofSeconds(1),
			Duration.ofSeconds(5),
			Duration.ofSeconds(15),
			Duration.ofSeconds(30),
			Duration.ofSeconds(60));
	private static final RouterProperties.Topology TOPOLOGY = new RouterProperties.Topology(
			"input.exchange",
			"input",
			"input.queue",
			"retry.exchange",
			List.of("retry.1s", "retry.5s", "retry.15s", "retry.30s", "retry.60s"),
			"dead.exchange",
			"dead",
			"dead.queue");

	@Test
	void choosesTheDefaultBackoffTierAndBoundsRetryCount() {
		assertPlan(0, null, "retry.1s", 1, Duration.ofSeconds(1));
		assertPlan(1, null, "retry.5s", 2, Duration.ofSeconds(5));
		assertPlan(2, null, "retry.15s", 3, Duration.ofSeconds(15));

		assertThat(select(3, null)).isEmpty();
	}

	@Test
	void roundsRetryAfterUpToTheNextTierAndCapsIt() {
		assertPlan(0, "3", "retry.5s", 1, Duration.ofSeconds(5));
		assertPlan(0, "6", "retry.15s", 1, Duration.ofSeconds(15));
		assertPlan(0, "120", "retry.60s", 1, Duration.ofSeconds(60));
	}

	@Test
	void acceptsHttpDateRetryAfterAndIgnoresInvalidOrPastValues() {
		String futureDate = DateTimeFormatter.RFC_1123_DATE_TIME.format(
				NOW.plusSeconds(6).atZone(ZoneOffset.UTC));
		assertPlan(0, futureDate, "retry.15s", 1, Duration.ofSeconds(15));
		assertPlan(0, "not-a-date", "retry.1s", 1, Duration.ofSeconds(1));
		assertPlan(0, "1.5", "retry.1s", 1, Duration.ofSeconds(1));

		String pastDate = DateTimeFormatter.RFC_1123_DATE_TIME.format(
				NOW.minusSeconds(30).atZone(ZoneOffset.UTC));
		assertPlan(0, pastDate, "retry.1s", 1, Duration.ofSeconds(1));
	}

	@Test
	void neverSelectsATierAboveTheConfiguredRetryAfterCap() {
		RouterProperties.Retry retry = new RouterProperties.Retry(
				3,
				DEFAULT_DELAYS,
				Duration.ofSeconds(10));

		Optional<RetryPolicy.RetryPlan> plan =
				RetryPolicy.select(retry, TOPOLOGY, 0, "60", NOW);

		assertThat(plan).contains(new RetryPolicy.RetryPlan(
				"retry.5s", 1, Duration.ofSeconds(5)));
	}

	private static void assertPlan(
			int currentRetryCount,
			String retryAfter,
			String expectedQueue,
			int expectedCount,
			Duration expectedDelay) {
		assertThat(select(currentRetryCount, retryAfter))
				.contains(new RetryPolicy.RetryPlan(expectedQueue, expectedCount, expectedDelay));
	}

	private static Optional<RetryPolicy.RetryPlan> select(int currentRetryCount, String retryAfter) {
		return RetryPolicy.select(
				new RouterProperties.Retry(3, DEFAULT_DELAYS, Duration.ofSeconds(60)),
				TOPOLOGY,
				currentRetryCount,
				retryAfter,
				NOW);
	}
}
