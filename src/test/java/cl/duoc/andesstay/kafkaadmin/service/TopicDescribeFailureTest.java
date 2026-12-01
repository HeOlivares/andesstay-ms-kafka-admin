package cl.duoc.andesstay.kafkaadmin.service;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.junit.jupiter.api.Test;

class TopicDescribeFailureTest {

	@Test
	void topicWithoutPartitionsIsIllegalState() throws Exception {
		AdminClient adminClient = mock(AdminClient.class);
		DescribeTopicsResult described = mock(DescribeTopicsResult.class);
		@SuppressWarnings("unchecked")
		KafkaFuture<Map<String, TopicDescription>> topics = mock(KafkaFuture.class);
		when(adminClient.describeTopics(anyCollection())).thenReturn(described);
		when(described.allTopicNames()).thenReturn(topics);
		when(topics.get(anyLong(), any(TimeUnit.class)))
				.thenReturn(Map.of("h05-empty", new TopicDescription("h05-empty", false, List.of())));

		KafkaAdminTopicOperations operations = new KafkaAdminTopicOperations(adminClient);
		IllegalStateException failure = assertThrows(IllegalStateException.class,
				() -> operations.describe("h05-empty"));

		assertTrue(failure.getMessage().contains("topic has no partitions"));
	}

	@Test
	void missingTopicConfigIsIllegalState() throws Exception {
		AdminClient adminClient = mock(AdminClient.class);
		DescribeTopicsResult described = mock(DescribeTopicsResult.class);
		DescribeConfigsResult configs = mock(DescribeConfigsResult.class);
		@SuppressWarnings("unchecked")
		KafkaFuture<Map<String, TopicDescription>> topics = mock(KafkaFuture.class);
		@SuppressWarnings("unchecked")
		KafkaFuture<Map<ConfigResource, Config>> describedConfigs = mock(KafkaFuture.class);
		Node node = new Node(1, "localhost", 9092);
		TopicDescription description = new TopicDescription(
				"h05-noconfig",
				false,
				List.of(new TopicPartitionInfo(0, node, List.of(node), List.of(node))));
		when(adminClient.describeTopics(anyCollection())).thenReturn(described);
		when(described.allTopicNames()).thenReturn(topics);
		when(topics.get(anyLong(), any(TimeUnit.class))).thenReturn(Map.of("h05-noconfig", description));
		when(adminClient.describeConfigs(anyCollection())).thenReturn(configs);
		when(configs.all()).thenReturn(describedConfigs);
		when(describedConfigs.get(anyLong(), any(TimeUnit.class))).thenReturn(Map.of(
				new ConfigResource(ConfigResource.Type.TOPIC, "h05-noconfig"),
				new Config(List.of())));

		KafkaAdminTopicOperations operations = new KafkaAdminTopicOperations(adminClient);
		IllegalStateException failure = assertThrows(IllegalStateException.class,
				() -> operations.describe("h05-noconfig"));

		assertTrue(failure.getMessage().contains("missing topic config"));
	}
}
