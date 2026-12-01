package cl.duoc.andesstay.kafkaadmin.service;

import cl.duoc.andesstay.kafkaadmin.dto.CreateTopicRequest;
import java.util.List;
import java.util.Map;

public interface KafkaTopicOperations {

	boolean exists(String name);

	void create(CreateTopicRequest request);

	void delete(String name);

	List<Map<String, Object>> list();

	Map<String, Object> describe(String name);
}
