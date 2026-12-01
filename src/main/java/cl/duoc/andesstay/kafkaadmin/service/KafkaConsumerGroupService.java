package cl.duoc.andesstay.kafkaadmin.service;

import java.util.Map;
import org.springframework.stereotype.Service;

@Service
public class KafkaConsumerGroupService {

	private final KafkaConsumerGroupOperations operations;

	public KafkaConsumerGroupService(KafkaConsumerGroupOperations operations) {
		this.operations = operations;
	}

	public Map<String, Object> describeGroup(String groupId) {
		KafkaResourceNames.requireValid(groupId);
		return operations.describe(groupId);
	}
}
