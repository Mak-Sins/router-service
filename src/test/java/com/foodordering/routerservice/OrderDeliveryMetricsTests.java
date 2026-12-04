package com.foodordering.routerservice;

import static org.assertj.core.api.Assertions.assertThat;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.prometheusmetrics.PrometheusConfig;
import io.micrometer.prometheusmetrics.PrometheusMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class OrderDeliveryMetricsTests {

	private SimpleMeterRegistry registry;
	private OrderDeliveryMetrics metrics;

	@BeforeEach
	void setUp() {
		registry = new SimpleMeterRegistry();
		metrics = new OrderDeliveryMetrics(registry);
	}

	@AfterEach
	void tearDown() {
		registry.close();
	}

	@Test
	void recordsOutcomeWithBoundedLabelsForUnknownOrderTypes() {
		metrics.recordOutcome(
				null,
				OrderDeliveryMetrics.Outcome.DEAD_LETTER,
				OrderDeliveryMetrics.FailureCategory.INVALID_JSON);

		Counter counter = registry.get(OrderDeliveryMetrics.DELIVERY_COUNTER)
				.tags(
						"order_type", "unknown",
						"outcome", "dead_letter",
						"failure_category", "invalid_json")
				.counter();

		assertThat(counter.count()).isEqualTo(1);
		assertThat(counter.getId().getTags()).hasSize(3);
	}

	@Test
	void recordsDownstreamAttemptDurationByOrderType() {
		Timer.Sample attempt = metrics.startAttempt();

		metrics.recordAttempt(attempt, OrderEnvelopeValidator.OrderType.ONLINE);

		Timer timer = registry.get(OrderDeliveryMetrics.DELIVERY_DURATION)
				.tag("order_type", "online")
				.timer();
		assertThat(timer.count()).isEqualTo(1);
	}

	@Test
	void exportsDashboardMetricNamesAndHistogramBuckets() {
		PrometheusMeterRegistry prometheusRegistry =
				new PrometheusMeterRegistry(PrometheusConfig.DEFAULT);
		try {
			OrderDeliveryMetrics prometheusMetrics = new OrderDeliveryMetrics(prometheusRegistry);
			Timer.Sample attempt = prometheusMetrics.startAttempt();
			prometheusMetrics.recordAttempt(attempt, OrderEnvelopeValidator.OrderType.ONLINE);
			prometheusMetrics.recordOutcome(
					OrderEnvelopeValidator.OrderType.ONLINE,
					OrderDeliveryMetrics.Outcome.SUCCESS,
					OrderDeliveryMetrics.FailureCategory.NONE);

			String scrape = prometheusRegistry.scrape();

			assertThat(scrape)
					.contains("food_order_delivery_total")
					.contains("food_order_delivery_duration_seconds_bucket")
					.contains("order_type=\"online\"")
					.contains("outcome=\"success\"")
					.contains("failure_category=\"none\"");
		} finally {
			prometheusRegistry.close();
		}
	}
}
