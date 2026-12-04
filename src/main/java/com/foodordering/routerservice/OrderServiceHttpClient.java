package com.foodordering.routerservice;

import java.net.URI;
import java.net.http.HttpClient;

import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.client.JdkClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestClient;

@Component
public class OrderServiceHttpClient {

	private static final String ORDERS_PATH = "/api/v1/orders";

	private final RestClient restClient;
	private final RouterProperties properties;

	public OrderServiceHttpClient(RouterProperties properties) {
		this.properties = properties;
		HttpClient httpClient = HttpClient.newBuilder()
				.connectTimeout(properties.http().connectTimeout())
				.build();
		JdkClientHttpRequestFactory requestFactory = new JdkClientHttpRequestFactory(httpClient);
		requestFactory.setReadTimeout(properties.http().responseTimeout());
		this.restClient = RestClient.builder().requestFactory(requestFactory).build();
	}

	public Response submit(OrderEnvelopeValidator.OrderType orderType, byte[] orderBody) {
		URI destination = switch (orderType) {
			case ONLINE -> ordersUri(properties.onlineOrderServiceUrl());
			case IN_STORE -> ordersUri(properties.inStoreOrderServiceUrl());
		};
		return restClient.post()
				.uri(destination)
				.contentType(MediaType.APPLICATION_JSON)
				.body(orderBody)
				.exchange((request, response) -> new Response(
						response.getStatusCode().value(),
						response.getHeaders().getFirst(HttpHeaders.RETRY_AFTER)));
	}

	private static URI ordersUri(URI serviceUrl) {
		String base = serviceUrl.toString();
		while (base.endsWith("/")) {
			base = base.substring(0, base.length() - 1);
		}
		return URI.create(base + ORDERS_PATH);
	}

	public record Response(int statusCode, String retryAfter) {
	}
}
