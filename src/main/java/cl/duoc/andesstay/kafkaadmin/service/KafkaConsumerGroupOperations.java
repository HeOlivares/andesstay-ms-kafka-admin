package cl.duoc.andesstay.kafkaadmin.service;

import java.util.Map;

public interface KafkaConsumerGroupOperations {

	Map<String, Object> describe(String groupId);
}
