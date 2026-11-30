package cl.duoc.andesstay.kafkaadmin.web;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import java.time.Duration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.http.MediaType;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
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

	private String topicJson(String name, int partitions, int replicationFactor, long retentionMs, String cleanupPolicy) {
		return """
				{"name":"%s","partitions":%d,"replicationFactor":%d,"retentionMs":%d,"cleanupPolicy":"%s"}
				""".formatted(name, partitions, replicationFactor, retentionMs, cleanupPolicy);
	}
}
