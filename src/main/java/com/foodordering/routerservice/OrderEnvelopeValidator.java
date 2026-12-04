package com.foodordering.routerservice;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.regex.Pattern;

import org.springframework.stereotype.Component;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
public class OrderEnvelopeValidator {

	private static final Pattern UUID_PATTERN = Pattern.compile(
			"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");

	private final ObjectMapper objectMapper;

	public OrderEnvelopeValidator(ObjectMapper objectMapper) {
		this.objectMapper = objectMapper;
	}

	public ValidationResult validate(byte[] body) {
		JsonNode order;
		try {
			order = objectMapper.readTree(body);
		} catch (JacksonException exception) {
			return ValidationResult.invalid(FailureReason.INVALID_JSON);
		}

		if (order == null || !order.isObject()) {
			return ValidationResult.invalid(FailureReason.INVALID_ORDER);
		}

		JsonNode schemaVersion = order.get("schemaVersion");
		if (schemaVersion == null || !schemaVersion.isNumber()) {
			return ValidationResult.invalid(FailureReason.INVALID_ORDER);
		}
		if (schemaVersion.decimalValue().compareTo(BigDecimal.ONE) != 0) {
			return ValidationResult.invalid(FailureReason.UNSUPPORTED_SCHEMA_VERSION);
		}

		JsonNode orderType = order.get("orderType");
		if (orderType == null || !orderType.isString()) {
			return ValidationResult.invalid(FailureReason.INVALID_ORDER);
		}
		OrderType supportedOrderType = switch (orderType.stringValue()) {
			case "ONLINE" -> OrderType.ONLINE;
			case "IN_STORE" -> OrderType.IN_STORE;
			default -> null;
		};
		if (supportedOrderType == null) {
			return ValidationResult.invalid(FailureReason.UNSUPPORTED_ORDER_TYPE);
		}

		if (!isValidOrderId(order.get("orderId"))
				|| !isValidTimestamp(order.get("submittedAt"))
				|| !isValidItems(order.get("items"))) {
			return ValidationResult.invalid(FailureReason.INVALID_ORDER);
		}

		return ValidationResult.valid(supportedOrderType);
	}

	private static boolean isValidOrderId(JsonNode orderId) {
		return orderId != null
				&& orderId.isString()
				&& UUID_PATTERN.matcher(orderId.stringValue()).matches();
	}

	private static boolean isValidTimestamp(JsonNode submittedAt) {
		if (submittedAt == null || !submittedAt.isString()) {
			return false;
		}
		try {
			OffsetDateTime.parse(submittedAt.stringValue());
			return true;
		} catch (DateTimeParseException exception) {
			return false;
		}
	}

	private static boolean isValidItems(JsonNode items) {
		if (items == null || !items.isArray() || items.isEmpty()) {
			return false;
		}
		for (JsonNode item : items) {
			if (!item.isObject()) {
				return false;
			}
			JsonNode productId = item.get("productId");
			if (productId == null || !productId.isString() || productId.stringValue().isEmpty()) {
				return false;
			}
			JsonNode quantity = item.get("quantity");
			if (quantity == null || !quantity.isNumber()
					|| quantity.decimalValue().stripTrailingZeros().scale() > 0
					|| quantity.decimalValue().compareTo(BigDecimal.ONE) < 0) {
				return false;
			}
		}
		return true;
	}

	public enum FailureReason {
		INVALID_JSON("invalid_json"),
		INVALID_ORDER("invalid_order"),
		INVALID_RETRY_COUNT("invalid_retry_count"),
		UNSUPPORTED_ORDER_TYPE("unsupported_order_type"),
		UNSUPPORTED_SCHEMA_VERSION("unsupported_schema_version");

		private final String headerValue;

		FailureReason(String headerValue) {
			this.headerValue = headerValue;
		}

		public String headerValue() {
			return headerValue;
		}
	}

	public enum OrderType {
		ONLINE,
		IN_STORE
	}

	public record ValidationResult(OrderType orderType, FailureReason failureReason) {

		static ValidationResult valid(OrderType orderType) {
			return new ValidationResult(orderType, null);
		}

		static ValidationResult invalid(FailureReason failureReason) {
			return new ValidationResult(null, failureReason);
		}

		public boolean isValid() {
			return failureReason == null;
		}
	}
}
