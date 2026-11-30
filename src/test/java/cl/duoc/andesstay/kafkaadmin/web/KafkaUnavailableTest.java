package cl.duoc.andesstay.kafkaadmin.web;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import cl.duoc.andesstay.kafkaadmin.service.KafkaAdminTopicOperations;
import cl.duoc.andesstay.kafkaadmin.service.KafkaTopicService;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.DisconnectException;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(controllers = TopicController.class)
@Import({ApiExceptionHandler.class, KafkaTopicService.class, KafkaAdminTopicOperations.class})
class KafkaUnavailableTest {

	@Autowired
	private MockMvc mockMvc;

	@MockitoBean
	private AdminClient adminClient;

	@Test
	void adminClientConnectionFailureReturns503() throws Exception {
		ListTopicsResult listed = mock(ListTopicsResult.class);
		@SuppressWarnings("unchecked")
		KafkaFuture<Set<String>> names = mock(KafkaFuture.class);
		when(adminClient.listTopics(any(ListTopicsOptions.class))).thenReturn(listed);
		when(listed.names()).thenReturn(names);
		when(names.get(anyLong(), any(TimeUnit.class)))
				.thenThrow(new ExecutionException(new DisconnectException("broker connection refused")));

		mockMvc.perform(get("/api/topics"))
				.andExpect(status().isServiceUnavailable())
				.andExpect(jsonPath("$.error").value("kafka is unavailable"))
				.andExpect(content().string(not(containsString("broker connection refused"))));
	}
}
