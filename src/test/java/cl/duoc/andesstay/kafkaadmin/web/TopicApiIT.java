package cl.duoc.andesstay.kafkaadmin.web;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

@SpringBootTest
@AutoConfigureMockMvc
class TopicApiIT {

	static final KafkaContainer KAFKA = new KafkaContainer(DockerImageName.parse("apache/kafka:3.8.1"))
			.withStartupTimeout(Duration.ofMinutes(3));

	static {
		KAFKA.start();
	}

	@DynamicPropertySource
	static void kafkaProperties(DynamicPropertyRegistry registry) {
		registry.add("andesstay.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
	}

	@AfterAll
	static void stopKafka() {
		KAFKA.stop();
	}

	@Autowired
	private MockMvc mockMvc;

	@Test
	void healthReportsKafkaConnected() throws Exception {
		mockMvc.perform(get("/api/health"))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.status").value("UP"))
				.andExpect(jsonPath("$.service").value("andesstay-ms-kafka-admin"))
				.andExpect(jsonPath("$.kafka").value("CONNECTED"));
	}

	@Test
	void createListAndDeleteRoundTrip() throws Exception {
		String body = topicJson("h04-lifecycle", 1, 1, 86_400_000, "delete");

		mockMvc.perform(post("/api/topics")
						.contentType(MediaType.APPLICATION_JSON)
						.content(body))
				.andExpect(status().isCreated())
				.andExpect(jsonPath("$.name").value("h04-lifecycle"))
				.andExpect(jsonPath("$.partitions").value(1))
				.andExpect(jsonPath("$.replicationFactor").value(1))
				.andExpect(jsonPath("$.retentionMs").value(86_400_000))
				.andExpect(jsonPath("$.cleanupPolicy").value("delete"));

		String listed = mockMvc.perform(get("/api/topics"))
				.andExpect(status().isOk())
				.andReturn()
				.getResponse()
				.getContentAsString();
		assertTrue(listed.contains("\"h04-lifecycle\""));
		assertTrue(listed.contains("\"replicationFactor\":1"));
		assertFalse(listed.contains("__consumer_offsets"));
		assertFalse(listed.contains("reservations.events"));
		assertFalse(listed.contains("reservations.activity"));

		mockMvc.perform(delete("/api/topics/h04-lifecycle"))
				.andExpect(status().isNoContent());

		String afterDelete = mockMvc.perform(get("/api/topics"))
				.andExpect(status().isOk())
				.andReturn()
				.getResponse()
				.getContentAsString();
		assertFalse(afterDelete.contains("h04-lifecycle"));
	}

	@Test
	void duplicateCreateReturns400() throws Exception {
		String body = topicJson("h04-duplicate", 1, 1, 3_600_000, "compact");

		mockMvc.perform(post("/api/topics")
						.contentType(MediaType.APPLICATION_JSON)
						.content(body))
				.andExpect(status().isCreated());

		mockMvc.perform(post("/api/topics")
						.contentType(MediaType.APPLICATION_JSON)
						.content(body))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").value("topic already exists: h04-duplicate"));
	}

	@Test
	void deleteMissingTopicReturns404() throws Exception {
		mockMvc.perform(delete("/api/topics/h04-missing"))
				.andExpect(status().isNotFound())
				.andExpect(jsonPath("$.error").value("topic not found: h04-missing"));
	}

	@Test
	void describeTopicMatchesCreateShape() throws Exception {
		mockMvc.perform(post("/api/topics")
						.contentType(MediaType.APPLICATION_JSON)
						.content(topicJson("h05-describe", 2, 1, 3_600_000, "compact")))
				.andExpect(status().isCreated());

		assertDescribedTopic("/api/topics/h05-describe", "h05-describe", 2, 1, 3_600_000, "compact");
	}

	@Test
	void describeMissingTopicReturns404() throws Exception {
		mockMvc.perform(get("/api/topics/h05-missing"))
				.andExpect(status().isNotFound())
				.andExpect(jsonPath("$.error").value("topic not found: h05-missing"));
	}

	@Test
	void describeMissingConsumerGroupReturns404() throws Exception {
		mockMvc.perform(get("/api/consumer-groups/h05-missing-group"))
				.andExpect(status().isNotFound())
				.andExpect(jsonPath("$.error").value("consumer group not found: h05-missing-group"));
	}

	@Test
	void invalidNamesReturn400() throws Exception {
		List<String> names = List.of(".", "..", " ", "bad name", "a".repeat(250));
		for (String name : names) {
			mockMvc.perform(get("/api/topics/{name}", name))
					.andExpect(status().isBadRequest())
					.andExpect(jsonPath("$.error").exists());
			mockMvc.perform(get("/api/consumer-groups/{groupId}", name))
					.andExpect(status().isBadRequest())
					.andExpect(jsonPath("$.error").exists());
		}
	}

	@Test
	void describeReservedTopicsCreatedWithRetentionAndCleanup() throws Exception {
		try (AdminClient admin = AdminClient.create(Map.of(
				AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers()))) {
			try {
				deleteTopicsQuietly(admin, "reservations.events", "reservations.activity");
				NewTopic events = new NewTopic("reservations.events", 1, (short) 1);
				events.configs(Map.of(
						TopicConfig.RETENTION_MS_CONFIG, Long.toString(86_400_000L),
						TopicConfig.CLEANUP_POLICY_CONFIG, "delete"));
				NewTopic activity = new NewTopic("reservations.activity", 2, (short) 1);
				activity.configs(Map.of(
						TopicConfig.RETENTION_MS_CONFIG, Long.toString(604_800_000L),
						TopicConfig.CLEANUP_POLICY_CONFIG, "compact"));
				admin.createTopics(List.of(events, activity)).all().get(15, TimeUnit.SECONDS);

				assertDescribedTopic(
						"/api/topics/reservations.events",
						"reservations.events",
						1,
						1,
						86_400_000,
						"delete");
				assertDescribedTopic(
						"/api/topics/reservations.activity",
						"reservations.activity",
						2,
						1,
						604_800_000,
						"compact");

				mockMvc.perform(post("/api/topics")
								.contentType(MediaType.APPLICATION_JSON)
								.content(topicJson("reservations.events", 1, 1, 86_400_000, "delete")))
						.andExpect(status().isBadRequest())
						.andExpect(jsonPath("$.error").value("topic is reserved: reservations.events"));
				mockMvc.perform(delete("/api/topics/reservations.activity"))
						.andExpect(status().isBadRequest())
						.andExpect(jsonPath("$.error").value("topic is reserved: reservations.activity"));

				assertDescribedTopic(
						"/api/topics/reservations.activity",
						"reservations.activity",
						2,
						1,
						604_800_000,
						"compact");
			}
			finally {
				deleteTopicsQuietly(admin, "reservations.events", "reservations.activity");
			}
		}
	}

	@Test
	void consumerGroupLagUsesCommittedOffsetOncePerPartition() throws Exception {
		String topic = "h05-lag";
		String groupId = "h05-lag-group";
		mockMvc.perform(post("/api/topics")
						.contentType(MediaType.APPLICATION_JSON)
						.content(topicJson(topic, 2, 1, 86_400_000, "delete")))
				.andExpect(status().isCreated());

		Map<String, Object> producerConfig = Map.of(
				ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
				ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
				ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
		try (KafkaProducer<String, String> producer = new KafkaProducer<>(producerConfig)) {
			for (int i = 0; i < 5; i++) {
				producer.send(new ProducerRecord<>(topic, 0, null, "p0-" + i)).get(15, TimeUnit.SECONDS);
			}
			for (int i = 0; i < 4; i++) {
				producer.send(new ProducerRecord<>(topic, 1, null, "p1-" + i)).get(15, TimeUnit.SECONDS);
			}
		}

		Map<String, Object> consumerConfig = Map.of(
				ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers(),
				ConsumerConfig.GROUP_ID_CONFIG, groupId,
				ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
				ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
				ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false,
				ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
		TopicPartition first = new TopicPartition(topic, 0);
		TopicPartition second = new TopicPartition(topic, 1);
		try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerConfig)) {
			consumer.subscribe(List.of(topic));
			long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
			boolean ready = false;
			while (System.nanoTime() < deadline) {
				consumer.poll(Duration.ofMillis(250));
				if (!consumer.assignment().contains(first) || !consumer.assignment().contains(second)) {
					continue;
				}
				try {
					consumer.commitSync(Map.of(first, new OffsetAndMetadata(2)));
				}
				catch (RuntimeException failure) {
					continue;
				}
				MvcResult result = mockMvc.perform(get("/api/consumer-groups/" + groupId)).andReturn();
				String body = result.getResponse().getContentAsString();
				if (result.getResponse().getStatus() == 200
						&& body.contains("\"state\":\"STABLE\"")
						&& body.contains("\"members\":1")
						&& body.contains("\"lag\":3")
						&& body.contains("\"lag\":4")) {
					ready = true;
					break;
				}
			}
			assertTrue(ready);

			mockMvc.perform(get("/api/consumer-groups/" + groupId))
					.andExpect(status().isOk())
					.andExpect(jsonPath("$.groupId").value(groupId))
					.andExpect(jsonPath("$.state").value("STABLE"))
					.andExpect(jsonPath("$.members").value(1))
					.andExpect(jsonPath("$.assignments.length()").value(2))
					.andExpect(jsonPath("$.assignments[0].topic").value(topic))
					.andExpect(jsonPath("$.assignments[0].partition").value(0))
					.andExpect(jsonPath("$.assignments[0].lag").value(3))
					.andExpect(jsonPath("$.assignments[1].topic").value(topic))
					.andExpect(jsonPath("$.assignments[1].partition").value(1))
					.andExpect(jsonPath("$.assignments[1].lag").value(4));
		}
	}

	private void assertDescribedTopic(
			String path,
			String name,
			int partitions,
			int replicationFactor,
			long retentionMs,
			String cleanupPolicy) throws Exception {
		MvcResult described = awaitDescribedTopic(path);
		status().isOk().match(described);
		jsonPath("$.name").value(name).match(described);
		jsonPath("$.partitions").value(partitions).match(described);
		jsonPath("$.replicationFactor").value(replicationFactor).match(described);
		jsonPath("$.retentionMs").value(retentionMs).match(described);
		jsonPath("$.cleanupPolicy").value(cleanupPolicy).match(described);
	}

	private MvcResult awaitDescribedTopic(String path) throws Exception {
		long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
		MvcResult last = null;
		while (true) {
			last = mockMvc.perform(get(path)).andReturn();
			int httpStatus = last.getResponse().getStatus();
			if (httpStatus == 200) {
				return last;
			}
			if (httpStatus != 404 || System.nanoTime() >= deadline) {
				status().isOk().match(last);
				return last;
			}
			Thread.sleep(200);
		}
	}

	private static void deleteTopicsQuietly(AdminClient admin, String... names) {
		try {
			admin.deleteTopics(List.of(names)).all().get(15, TimeUnit.SECONDS);
		}
		catch (Exception ignored) {
			// The reserved topics may already be gone. Cleanup must not hide the assertion.
		}
	}

	private String topicJson(String name, int partitions, int replicationFactor, long retentionMs, String cleanupPolicy) {
		return """
				{"name":"%s","partitions":%d,"replicationFactor":%d,"retentionMs":%d,"cleanupPolicy":"%s"}
				""".formatted(name, partitions, replicationFactor, retentionMs, cleanupPolicy);
	}
}
