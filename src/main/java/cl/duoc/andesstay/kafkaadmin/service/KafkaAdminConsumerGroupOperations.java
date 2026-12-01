package cl.duoc.andesstay.kafkaadmin.service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.ListOffsetsResult.ListOffsetsResultInfo;
import org.apache.kafka.clients.admin.MemberDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.stereotype.Component;

@Component
public class KafkaAdminConsumerGroupOperations implements KafkaConsumerGroupOperations {

	private final AdminClient adminClient;

	public KafkaAdminConsumerGroupOperations(AdminClient adminClient) {
		this.adminClient = adminClient;
	}

	@Override
	public Map<String, Object> describe(String groupId) {
		Collection<ConsumerGroupListing> listings = KafkaAdminFutures.await(
				adminClient.listConsumerGroups().all(),
				KafkaAdminFutures.Target.GROUP,
				groupId);
		boolean found = false;
		for (ConsumerGroupListing listing : listings) {
			if (groupId.equals(listing.groupId())) {
				found = true;
				break;
			}
		}
		if (!found) {
			throw new ResourceNotFoundException("consumer group not found: " + groupId);
		}

		Map<String, ConsumerGroupDescription> described = KafkaAdminFutures.await(
				adminClient.describeConsumerGroups(List.of(groupId)).all(),
				KafkaAdminFutures.Target.GROUP,
				groupId);
		ConsumerGroupDescription description = described.get(groupId);
		if (description == null) {
			throw new ResourceNotFoundException("consumer group not found: " + groupId);
		}

		Map<TopicPartition, OffsetAndMetadata> committed = KafkaAdminFutures.await(
				adminClient.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata(),
				KafkaAdminFutures.Target.GROUP,
				groupId);
		Map<TopicPartition, Long> committedOffsets = new HashMap<>();
		for (Map.Entry<TopicPartition, OffsetAndMetadata> entry : committed.entrySet()) {
			if (entry.getValue() != null) {
				committedOffsets.put(entry.getKey(), entry.getValue().offset());
			}
		}

		Set<TopicPartition> partitions = new TreeSet<>(Comparator.comparing(TopicPartition::topic)
				.thenComparingInt(TopicPartition::partition));
		for (MemberDescription member : description.members()) {
			partitions.addAll(member.assignment().topicPartitions());
		}
		partitions.addAll(committedOffsets.keySet());

		Map<TopicPartition, ListOffsetsResultInfo> endOffsets = Map.of();
		if (!partitions.isEmpty()) {
			Map<TopicPartition, OffsetSpec> request = new LinkedHashMap<>();
			for (TopicPartition partition : partitions) {
				request.put(partition, OffsetSpec.latest());
			}
			endOffsets = KafkaAdminFutures.await(
					adminClient.listOffsets(request).all(),
					KafkaAdminFutures.Target.GROUP,
					groupId);
		}

		List<Map<String, Object>> assignments = new ArrayList<>();
		for (TopicPartition partition : partitions) {
			ListOffsetsResultInfo info = endOffsets.get(partition);
			if (info == null || info.offset() < 0) {
				throw new IllegalStateException(
						"missing log end offset for " + partition.topic() + "-" + partition.partition());
			}
			Long committedOffset = committedOffsets.get(partition);
			long lag = committedOffset == null ? info.offset() : info.offset() - committedOffset;
			Map<String, Object> assignment = new LinkedHashMap<>();
			assignment.put("topic", partition.topic());
			assignment.put("partition", partition.partition());
			assignment.put("lag", lag);
			assignments.add(assignment);
		}

		Map<String, Object> body = new LinkedHashMap<>();
		body.put("groupId", groupId);
		body.put("state", description.state().name());
		body.put("members", description.members().size());
		body.put("assignments", assignments);
		return body;
	}
}
