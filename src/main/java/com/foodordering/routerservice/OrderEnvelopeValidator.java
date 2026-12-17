package com.foodordering.routerservice;

import java.math.BigDecimal;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Set;
import java.util.regex.Pattern;

import org.springframework.stereotype.Component;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

@Component
public class OrderEnvelopeValidator {

	private static final Pattern UUID_PATTERN = Pattern.compile(
			"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$");
	private static final Set<String> SUPPORTED_CITIES = Set.of(
			"Beograd", "Novi Sad", "Niš", "Kragujevac", "Subotica");
	private static final Set<String> SUPPORTED_STREETS = Set.of(
			"Nigrutinova", "Moskrijeva", "Mikrijeva", "Teslina", "Ajnštajnova",
			"Duleta Pacova", "Maksimova", "Babina", "Dedina", "Ćalova", "Kevina",
			"Kevina Pantera", "Lebronova");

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
		BigDecimal version = schemaVersion.decimalValue();
		boolean isV1 = version.compareTo(BigDecimal.ONE) == 0;
		boolean isV2 = version.compareTo(BigDecimal.valueOf(2)) == 0;
		if (!isV1 && !isV2) {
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
		if (isV2 && !isValidV2Fulfillment(order, supportedOrderType)) {
			return ValidationResult.invalid(FailureReason.INVALID_ORDER);
		}

		return ValidationResult.valid(supportedOrderType);
	}

	private static boolean isValidV2Fulfillment(JsonNode order, OrderType orderType) {
		JsonNode fulfillmentType = order.get("fulfillmentType");
		if (fulfillmentType == null || !fulfillmentType.isString()) {
			return false;
		}

		return switch (orderType) {
			case ONLINE -> "DELIVERY".equals(fulfillmentType.stringValue())
					&& isValidDeliveryAddress(order.get("deliveryAddress"));
			case IN_STORE -> switch (fulfillmentType.stringValue()) {
				case "DELIVERY" -> isValidDeliveryAddress(order.get("deliveryAddress"));
				case "PICKUP" -> order.get("deliveryAddress") == null
						|| isValidDeliveryAddress(order.get("deliveryAddress"));
				default -> false;
			};
		};
	}

	private static boolean isValidDeliveryAddress(JsonNode address) {
		if (address == null || !address.isObject()) {
			return false;
		}

		JsonNode city = address.get("city");
		JsonNode streetName = address.get("streetName");
		JsonNode houseNumber = address.get("houseNumber");
		if (city == null || !city.isString() || !SUPPORTED_CITIES.contains(city.stringValue())
				|| streetName == null || !streetName.isString()
				|| !SUPPORTED_STREETS.contains(streetName.stringValue())
				|| houseNumber == null || !houseNumber.isNumber()
				|| !isInteger(houseNumber)
				|| houseNumber.decimalValue().compareTo(BigDecimal.ONE) < 0
				|| houseNumber.decimalValue().compareTo(BigDecimal.valueOf(50)) > 0) {
			return false;
		}
		return address.size() == 3;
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

	private static boolean isInteger(JsonNode value) {
		return value.decimalValue().stripTrailingZeros().scale() <= 0;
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
