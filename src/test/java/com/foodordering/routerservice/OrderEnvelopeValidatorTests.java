package com.foodordering.routerservice;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.charset.StandardCharsets;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.json.JsonMapper;

class OrderEnvelopeValidatorTests {

	private static final String VALID_ADDRESS =
			"{\"city\":\"Beograd\",\"streetName\":\"Nigrutinova\",\"houseNumber\":10}";

	private final OrderEnvelopeValidator validator =
			new OrderEnvelopeValidator(JsonMapper.builder().build());

	@Test
	void acceptsValidV1AndV2Orders() {
		assertValid(order(1, "ONLINE", null, null), OrderEnvelopeValidator.OrderType.ONLINE);
		assertValid(order(1, "IN_STORE", null, null), OrderEnvelopeValidator.OrderType.IN_STORE);
		assertValid(order(2, "ONLINE", "DELIVERY", VALID_ADDRESS),
				OrderEnvelopeValidator.OrderType.ONLINE);
		assertValid(order(2, "IN_STORE", "DELIVERY", VALID_ADDRESS),
				OrderEnvelopeValidator.OrderType.IN_STORE);
		assertValid(order(2, "IN_STORE", "PICKUP", null),
				OrderEnvelopeValidator.OrderType.IN_STORE);
	}

	@Test
	void rejectsV2OrdersWithInvalidFulfillmentOrDeliveryAddress() {
		assertInvalid(order(2, "ONLINE", "PICKUP", VALID_ADDRESS));
		assertInvalid(order(2, "IN_STORE", "CURBSIDE", VALID_ADDRESS));
		assertInvalid(order(2, "ONLINE", "DELIVERY", null));
		assertInvalid(order(2, "IN_STORE", "DELIVERY",
				"{\"city\":\"Unsupported\",\"streetName\":\"Nigrutinova\",\"houseNumber\":10}"));
		assertInvalid(order(2, "IN_STORE", "DELIVERY",
				"{\"city\":\"Beograd\",\"streetName\":\"Nigrutinova\",\"houseNumber\":51}"));
		assertInvalid(order(2, "IN_STORE", "DELIVERY",
				"{\"city\":\"Beograd\",\"streetName\":\"Nigrutinova\",\"houseNumber\":10,\"unit\":\"A\"}"));
	}

	@Test
	void rejectsV2OrdersWithInvalidCommonFields() {
		String validOrder = order(2, "ONLINE", "DELIVERY", VALID_ADDRESS);

		assertInvalid(validOrder.replace(
				"11111111-1111-4111-8111-111111111111", "not-a-uuid"));
		assertInvalid(validOrder.replace("\"quantity\":2", "\"quantity\":0"));
	}

	@Test
	void rejectsUnsupportedSchemaVersionsIncludingV3() {
		assertInvalid(
				order(3, "ONLINE", "DELIVERY", VALID_ADDRESS),
				OrderEnvelopeValidator.FailureReason.UNSUPPORTED_SCHEMA_VERSION);
	}

	private void assertValid(String order, OrderEnvelopeValidator.OrderType expectedOrderType) {
		OrderEnvelopeValidator.ValidationResult result = validate(order);

		assertThat(result.isValid()).isTrue();
		assertThat(result.orderType()).isEqualTo(expectedOrderType);
	}

	private void assertInvalid(String order) {
		assertInvalid(order, OrderEnvelopeValidator.FailureReason.INVALID_ORDER);
	}

	private void assertInvalid(
			String order,
			OrderEnvelopeValidator.FailureReason expectedFailureReason) {
		OrderEnvelopeValidator.ValidationResult result = validate(order);

		assertThat(result.isValid()).isFalse();
		assertThat(result.failureReason()).isEqualTo(expectedFailureReason);
	}

	private OrderEnvelopeValidator.ValidationResult validate(String order) {
		return validator.validate(order.getBytes(StandardCharsets.UTF_8));
	}

	private static String order(
			int schemaVersion,
			String orderType,
			String fulfillmentType,
			String deliveryAddress) {
		String fulfillmentFields = "";
		if (fulfillmentType != null) {
			fulfillmentFields = ",\n\"fulfillmentType\":\"" + fulfillmentType + "\"";
			if (deliveryAddress != null) {
				fulfillmentFields += ",\n\"deliveryAddress\":" + deliveryAddress;
			}
		}

		return """
				{
				  "schemaVersion":%d,
				  "orderId":"11111111-1111-4111-8111-111111111111",
				  "orderType":"%s",
				  "submittedAt":"2026-12-02T10:00:00Z",
				  "items":[{"productId":"burger","quantity":2}]%s
				}
				""".formatted(schemaVersion, orderType, fulfillmentFields);
	}
}
