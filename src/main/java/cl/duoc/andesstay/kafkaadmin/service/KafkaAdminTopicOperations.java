package cl.duoc.andesstay.kafkaadmin.service;

import cl.duoc.andesstay.kafkaadmin.dto.CreateTopicRequest;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.stereotype.Component;

@Component
public class KafkaAdminTopicOperations implements KafkaTopicOperations {

	private static final long TIMEOUT_SECONDS = 15;

	private final AdminClient adminClient;

	public KafkaAdminTopicOperations(AdminClient adminClient) {
		this.adminClient = adminClient;
	}

	@Override
	public boolean exists(String name) {
		return listNames().contains(name);
	}

	@Override
	public void create(CreateTopicRequest request) {
		NewTopic topic = new NewTopic(request.name(), request.partitions(), request.replicationFactor().shortValue());
		topic.configs(Map.of(
				TopicConfig.RETENTION_MS_CONFIG, Long.toString(request.retentionMs()),
				TopicConfig.CLEANUP_POLICY_CONFIG, request.cleanupPolicy()));
		await(adminClient.createTopics(List.of(topic)).all(), request.name());
	}

	@Override
	public void delete(String name) {
		await(adminClient.deleteTopics(List.of(name)).all(), name);
	}

	@Override
	public List<Map<String, Object>> list() {
		Set<String> names = listNames();
		if (names.isEmpty()) {
			return List.of();
		}
		List<ConfigResource> resources = names.stream()
				.map(name -> new ConfigResource(ConfigResource.Type.TOPIC, name))
				.toList();
		Map<String, TopicDescription> descriptions = await(adminClient.describeTopics(names).allTopicNames(), "");
		Map<ConfigResource, Config> described = await(adminClient.describeConfigs(resources).all(), "");
		Map<String, Config> configs = new HashMap<>();
		described.forEach((resource, config) -> configs.put(resource.name(), config));
		List<Map<String, Object>> topics = new ArrayList<>();
		for (String name : names) {
			TopicDescription description = descriptions.get(name);
			if (description == null || description.partitions().isEmpty()) {
				throw new IllegalStateException("topic has no partitions: " + name);
			}
			Config config = configs.get(name);
			int partitions = description.partitions().size();
			int replicationFactor = description.partitions().get(0).replicas().size();
			topics.add(KafkaTopicService.view(
					name,
					partitions,
					replicationFactor,
					Long.parseLong(configValue(config, TopicConfig.RETENTION_MS_CONFIG)),
					configValue(config, TopicConfig.CLEANUP_POLICY_CONFIG)));
		}
		topics.sort(Comparator.comparing(topic -> String.valueOf(topic.get("name"))));
		return topics;
	}

	private Set<String> listNames() {
		return await(adminClient.listTopics(new ListTopicsOptions().listInternal(false)).names(), "");
	}

	private String configValue(Config config, String key) {
		if (config == null || config.get(key) == null || config.get(key).value() == null) {
			throw new IllegalStateException("missing topic config " + key);
		}
		return config.get(key).value();
	}

	private <T> T await(KafkaFuture<T> future, String name) {
		try {
			return future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
		}
		catch (InterruptedException failure) {
			Thread.currentThread().interrupt();
			throw new IllegalStateException("kafka admin request interrupted", failure);
		}
		catch (TimeoutException failure) {
			throw new IllegalStateException("kafka admin request timed out", failure);
		}
		catch (ExecutionException failure) {
			throw mapFailure(failure, name);
		}
	}

	private RuntimeException mapFailure(Throwable failure, String name) {
		Throwable cause = unwrap(failure);
		if (cause instanceof UnknownTopicOrPartitionException) {
			return new ResourceNotFoundException("topic not found: " + name);
		}
		if (cause instanceof TopicExistsException) {
			return new IllegalArgumentException("topic already exists: " + name);
		}
		if (cause instanceof InvalidReplicationFactorException
				|| cause instanceof InvalidPartitionsException
				|| cause instanceof InvalidConfigurationException) {
			String message = cause.getMessage() == null ? "invalid topic configuration" : cause.getMessage();
			return new IllegalArgumentException(message);
		}
		return new IllegalStateException("kafka admin request failed", failure);
	}

	private Throwable unwrap(Throwable failure) {
		Throwable current = failure;
		while (current.getCause() != null
				&& (current instanceof ExecutionException || current instanceof java.util.concurrent.CompletionException)) {
			current = current.getCause();
		}
		return current;
	}
}
