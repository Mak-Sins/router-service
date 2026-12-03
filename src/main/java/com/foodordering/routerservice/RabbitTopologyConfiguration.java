package com.foodordering.routerservice;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.BindingBuilder;
import org.springframework.amqp.core.Declarable;
import org.springframework.amqp.core.Declarables;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.QueueBuilder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
class RabbitTopologyConfiguration {

	@Bean
	Declarables routerTopology(RouterProperties properties) {
		RouterProperties.Topology topology = properties.topology();
		DirectExchange inputExchange = new DirectExchange(topology.inputExchange(), true, false);
		DirectExchange retryExchange = new DirectExchange(topology.retryExchange(), true, false);
		DirectExchange deadLetterExchange =
				new DirectExchange(topology.deadLetterExchange(), true, false);

		Queue inputQueue = QueueBuilder.durable(topology.inputQueue()).quorum().build();
		Queue deadLetterQueue = QueueBuilder.durable(topology.deadLetterQueue()).build();

		List<Declarable> declarations = new ArrayList<>();
		declarations.add(inputExchange);
		declarations.add(retryExchange);
		declarations.add(deadLetterExchange);
		declarations.add(inputQueue);
		declarations.add(deadLetterQueue);
		declarations.add(BindingBuilder.bind(inputQueue)
				.to(inputExchange)
				.with(topology.inputRoutingKey()));
		declarations.add(BindingBuilder.bind(deadLetterQueue)
				.to(deadLetterExchange)
				.with(topology.deadLetterRoutingKey()));

		List<String> retryQueues = topology.retryQueues();
		List<Duration> delayTiers = properties.retry().delayTiers();
		for (int index = 0; index < retryQueues.size(); index++) {
			String queueName = retryQueues.get(index);
			Queue retryQueue = QueueBuilder.durable(queueName)
					.quorum()
					.withArgument("x-message-ttl", delayTiers.get(index).toMillis())
					.deadLetterExchange(topology.inputExchange())
					.deadLetterRoutingKey(topology.inputRoutingKey())
					.withArgument("x-dead-letter-strategy", "at-least-once")
					.withArgument("x-overflow", "reject-publish")
					.build();
			declarations.add(retryQueue);
			declarations.add(BindingBuilder.bind(retryQueue).to(retryExchange).with(queueName));
		}

		return new Declarables(declarations);
	}
}
