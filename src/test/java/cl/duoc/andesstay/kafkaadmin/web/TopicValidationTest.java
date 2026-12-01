package cl.duoc.andesstay.kafkaadmin.web;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import cl.duoc.andesstay.kafkaadmin.dto.CreateTopicRequest;
import cl.duoc.andesstay.kafkaadmin.service.KafkaTopicOperations;
import cl.duoc.andesstay.kafkaadmin.service.KafkaTopicService;
import java.util.LinkedHashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(controllers = TopicController.class)
@Import({ApiExceptionHandler.class, KafkaTopicService.class})
class TopicValidationTest {

	@Autowired
	private MockMvc mockMvc;

	@MockitoBean
	private KafkaTopicOperations operations;

	@Test
	void blankNameReturns400() throws Exception {
		mockMvc.perform(post("/api/topics")
						.contentType(MediaType.APPLICATION_JSON)
						.content(topicJson("  ", 1, 1, 86_400_000, "delete")))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").exists());

		verifyNoInteractions(operations);
	}

	@Test
	void zeroPartitionsReturns400() throws Exception {
		mockMvc.perform(post("/api/topics")
						.contentType(MediaType.APPLICATION_JSON)
						.content(topicJson("h04-invalid", 0, 1, 86_400_000, "delete")))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").value("partitions must be at least 1"));

		verifyNoInteractions(operations);
	}

	@Test
	void replicationFactorAboveThreeReturns400() throws Exception {
		mockMvc.perform(post("/api/topics")
						.contentType(MediaType.APPLICATION_JSON)
						.content(topicJson("h04-invalid", 1, 4, 86_400_000, "delete")))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").value("replicationFactor must be at most 3"));

		verifyNoInteractions(operations);
	}

	@Test
	void unknownCleanupPolicyReturns400() throws Exception {
		mockMvc.perform(post("/api/topics")
						.contentType(MediaType.APPLICATION_JSON)
						.content(topicJson("h04-invalid", 1, 1, 86_400_000, "compact,delete")))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").exists());

		verifyNoInteractions(operations);
	}

	@Test
	void malformedJsonReturns400() throws Exception {
		mockMvc.perform(post("/api/topics")
						.contentType(MediaType.APPLICATION_JSON)
						.content("{"))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").value("request body is invalid or malformed JSON"));

		verifyNoInteractions(operations);
	}

	@Test
	void existingNameReturns400() throws Exception {
		when(operations.exists("h04-exists")).thenReturn(true);

		mockMvc.perform(post("/api/topics")
						.contentType(MediaType.APPLICATION_JSON)
						.content(topicJson("h04-exists", 1, 1, 86_400_000, "delete")))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").value("topic already exists: h04-exists"));

		verify(operations, never()).create(any(CreateTopicRequest.class));
	}

	@ParameterizedTest
	@ValueSource(strings = {".", ".."})
	void dotOnlyNameReturns400(String name) throws Exception {
		mockMvc.perform(post("/api/topics")
						.contentType(MediaType.APPLICATION_JSON)
						.content(topicJson(name, 1, 1, 86_400_000, "delete")))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").value("name must not be '.' or '..'"));

		verifyNoInteractions(operations);
	}

	@ParameterizedTest
	@ValueSource(strings = {"reservations.events", "reservations.activity"})
	void postReservedTopicReturns400(String name) throws Exception {
		mockMvc.perform(post("/api/topics")
						.contentType(MediaType.APPLICATION_JSON)
						.content(topicJson(name, 3, 3, 86_400_000, "delete")))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").value("topic is reserved: " + name));

		verifyNoInteractions(operations);
	}

	@ParameterizedTest
	@ValueSource(strings = {"reservations.events", "reservations.activity"})
	void deleteReservedTopicReturns400(String name) throws Exception {
		mockMvc.perform(delete("/api/topics/" + name))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").value("topic is reserved: " + name));

		verifyNoInteractions(operations);
	}

	@ParameterizedTest
	@ValueSource(strings = {".", ".."})
	void describeDotNameReturns400(String name) throws Exception {
		mockMvc.perform(get("/api/topics/{name}", name))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").value("name must not be '.' or '..'"));

		verifyNoInteractions(operations);
	}

	@Test
	void describeBlankNameReturns400() throws Exception {
		mockMvc.perform(get("/api/topics/{name}", " "))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").value("name must not be blank"));

		verifyNoInteractions(operations);
	}

	@Test
	void describeIllegalCharacterReturns400() throws Exception {
		mockMvc.perform(get("/api/topics/{name}", "bad name"))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").value("name must contain only letters, digits, '.', '_' or '-'"));

		verifyNoInteractions(operations);
	}

	@Test
	void describeTooLongNameReturns400() throws Exception {
		mockMvc.perform(get("/api/topics/{name}", "a".repeat(250)))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").value("name must be at most 249 characters"));

		verifyNoInteractions(operations);
	}

	@ParameterizedTest
	@ValueSource(strings = {"reservations.events", "reservations.activity"})
	void describeReservedTopicIsAllowed(String name) throws Exception {
		Map<String, Object> body = new LinkedHashMap<>();
		body.put("name", name);
		body.put("partitions", 1);
		body.put("replicationFactor", 1);
		body.put("retentionMs", 86_400_000L);
		body.put("cleanupPolicy", "delete");
		when(operations.describe(name)).thenReturn(body);

		mockMvc.perform(get("/api/topics/{name}", name))
				.andExpect(status().isOk())
				.andExpect(jsonPath("$.name").value(name))
				.andExpect(jsonPath("$.partitions").value(1))
				.andExpect(jsonPath("$.replicationFactor").value(1))
				.andExpect(jsonPath("$.retentionMs").value(86_400_000))
				.andExpect(jsonPath("$.cleanupPolicy").value("delete"));

		verify(operations).describe(name);
	}

	@Test
	void replicationFactorThreeIsAcceptedWithoutBroker() throws Exception {
		when(operations.exists("h04-rf3")).thenReturn(false);

		mockMvc.perform(post("/api/topics")
						.contentType(MediaType.APPLICATION_JSON)
						.content(topicJson("h04-rf3", 3, 3, 604_800_000, "delete")))
				.andExpect(status().isCreated())
				.andExpect(jsonPath("$.name").value("h04-rf3"))
				.andExpect(jsonPath("$.replicationFactor").value(3));

		verify(operations).create(org.mockito.ArgumentMatchers.argThat(request ->
				request.replicationFactor() == 3 && "h04-rf3".equals(request.name())));
	}

	private String topicJson(String name, int partitions, int replicationFactor, long retentionMs, String cleanupPolicy) {
		return """
				{"name":"%s","partitions":%d,"replicationFactor":%d,"retentionMs":%d,"cleanupPolicy":"%s"}
				""".formatted(name, partitions, replicationFactor, retentionMs, cleanupPolicy);
	}
}
