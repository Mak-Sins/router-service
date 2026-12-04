package com.foodordering.routerservice;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.stereotype.Component;

@Component
public class OrderDeliveryMetrics {

	static final String DELIVERY_COUNTER = "food_order_delivery";
	static final String DELIVERY_DURATION = "food_order_delivery_duration";

	private final MeterRegistry registry;

	public OrderDeliveryMetrics(MeterRegistry registry) {
		this.registry = registry;
	}

	public Timer.Sample startAttempt() {
		return Timer.start(registry);
	}

	public void recordAttempt(Timer.Sample attempt, OrderEnvelopeValidator.OrderType orderType) {
		attempt.stop(Timer.builder(DELIVERY_DURATION)
				.tag("order_type", orderTypeLabel(orderType))
				.publishPercentileHistogram()
				.register(registry));
	}

	public void recordOutcome(
			OrderEnvelopeValidator.OrderType orderType,
			Outcome outcome,
			FailureCategory failureCategory) {
		Counter.builder(DELIVERY_COUNTER)
				.tag("order_type", orderTypeLabel(orderType))
				.tag("outcome", outcome.label())
				.tag("failure_category", failureCategory.label())
				.register(registry)
				.increment();
	}

	private static String orderTypeLabel(OrderEnvelopeValidator.OrderType orderType) {
		if (orderType == null) {
			return "unknown";
		}
		return switch (orderType) {
			case ONLINE -> "online";
			case IN_STORE -> "in_store";
		};
	}

	public enum Outcome {
		SUCCESS("success"),
		RETRY("retry"),
		DEAD_LETTER("dead_letter");

		private final String label;

		Outcome(String label) {
			this.label = label;
		}

		String label() {
			return label;
		}
	}

	public enum FailureCategory {
		NONE("none"),
		INVALID_JSON("invalid_json"),
		INVALID_ORDER("invalid_order"),
		INVALID_RETRY_COUNT("invalid_retry_count"),
		UNSUPPORTED_ORDER_TYPE("unsupported_order_type"),
		UNSUPPORTED_SCHEMA_VERSION("unsupported_schema_version"),
		NON_RETRYABLE_HTTP_STATUS("non_retryable_http_status"),
		RETRIES_EXHAUSTED("retries_exhausted"),
		DOWNSTREAM_UNAVAILABLE("downstream_unavailable"),
		TRANSIENT_HTTP_STATUS("transient_http_status");

		private final String label;

		FailureCategory(String label) {
			this.label = label;
		}

		String label() {
			return label;
		}
	}
}
