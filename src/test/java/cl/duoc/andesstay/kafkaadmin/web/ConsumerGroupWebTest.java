package cl.duoc.andesstay.kafkaadmin.web;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.not;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

import cl.duoc.andesstay.kafkaadmin.service.KafkaAdminConsumerGroupOperations;
import cl.duoc.andesstay.kafkaadmin.service.KafkaConsumerGroupService;
import java.util.Collection;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.ListConsumerGroupsResult;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.DisconnectException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.context.annotation.Import;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(controllers = ConsumerGroupController.class)
@Import({ApiExceptionHandler.class, KafkaConsumerGroupService.class, KafkaAdminConsumerGroupOperations.class})
class ConsumerGroupWebTest {

	@Autowired
	private MockMvc mockMvc;

	@MockitoBean
	private AdminClient adminClient;

	@ParameterizedTest
	@ValueSource(strings = {".", ".."})
	void dotGroupIdReturns400(String groupId) throws Exception {
		mockMvc.perform(get("/api/consumer-groups/{groupId}", groupId))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").value("name must not be '.' or '..'"));

		verifyNoInteractions(adminClient);
	}

	@Test
	void blankGroupIdReturns400() throws Exception {
		mockMvc.perform(get("/api/consumer-groups/{groupId}", " "))
				.andExpect(status().isBadRequest())
				.andExpect(jsonPath("$.error").value("name must not be blank"));

		verifyNoInteractions(adminClient);
	}

	@Test
	void connectionFailureReturns503WithoutClientMessage() throws Exception {
		ListConsumerGroupsResult listed = mock(ListConsumerGroupsResult.class);
		@SuppressWarnings("unchecked")
		KafkaFuture<Collection<ConsumerGroupListing>> groups = mock(KafkaFuture.class);
		when(adminClient.listConsumerGroups()).thenReturn(listed);
		when(listed.all()).thenReturn(groups);
		when(groups.get(anyLong(), any(TimeUnit.class)))
				.thenThrow(new ExecutionException(new DisconnectException("group coordinator unreachable")));

		mockMvc.perform(get("/api/consumer-groups/h05-group"))
				.andExpect(status().isServiceUnavailable())
				.andExpect(jsonPath("$.error").value("kafka is unavailable"))
				.andExpect(content().string(not(containsString("group coordinator unreachable"))));
	}
}
