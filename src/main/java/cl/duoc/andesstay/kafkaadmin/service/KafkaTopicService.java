package cl.duoc.andesstay.kafkaadmin.service;

import cl.duoc.andesstay.kafkaadmin.dto.CreateTopicRequest;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.springframework.stereotype.Service;

@Service
public class KafkaTopicService {

	static final Set<String> RESERVED_TOPICS = Set.of("reservations.events", "reservations.activity");

	private final KafkaTopicOperations operations;

	public KafkaTopicService(KafkaTopicOperations operations) {
		this.operations = operations;
	}

	public Map<String, Object> createTopic(CreateTopicRequest request) {
		rejectReserved(request.name());
		if (operations.exists(request.name())) {
			throw new IllegalArgumentException("topic already exists: " + request.name());
		}
		operations.create(request);
		return view(
				request.name(),
				request.partitions(),
				request.replicationFactor(),
				request.retentionMs(),
				request.cleanupPolicy());
	}

	public List<Map<String, Object>> listTopics() {
		return operations.list();
	}

	public void deleteTopic(String name) {
		rejectReserved(name);
		if (!operations.exists(name)) {
			throw new ResourceNotFoundException("topic not found: " + name);
		}
		operations.delete(name);
	}

	public Map<String, Object> describeTopic(String name) {
		KafkaResourceNames.requireValid(name);
		return operations.describe(name);
	}

	private void rejectReserved(String name) {
		if (RESERVED_TOPICS.contains(name)) {
			throw new IllegalArgumentException("topic is reserved: " + name);
		}
	}

	static Map<String, Object> view(
			String name,
			int partitions,
			int replicationFactor,
			long retentionMs,
			String cleanupPolicy) {
		Map<String, Object> body = new LinkedHashMap<>();
		body.put("name", name);
		body.put("partitions", partitions);
		body.put("replicationFactor", replicationFactor);
		body.put("retentionMs", retentionMs);
		body.put("cleanupPolicy", cleanupPolicy);
		return body;
	}
}
