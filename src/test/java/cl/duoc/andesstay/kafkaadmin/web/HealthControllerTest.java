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

import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.common.KafkaFuture;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

@WebMvcTest(controllers = HealthController.class)
class HealthControllerTest {

	@Autowired
	private MockMvc mockMvc;

	@MockitoBean
	private AdminClient adminClient;

	@Test
	void kafkaTimeoutReturns503() throws Exception {
		DescribeClusterResult described = mock(DescribeClusterResult.class);
		@SuppressWarnings("unchecked")
		KafkaFuture<String> clusterId = mock(KafkaFuture.class);
		when(adminClient.describeCluster()).thenReturn(described);
		when(described.clusterId()).thenReturn(clusterId);
		when(clusterId.get(anyLong(), any(TimeUnit.class))).thenThrow(new TimeoutException("cluster timed out"));

		mockMvc.perform(get("/api/health"))
				.andExpect(status().isServiceUnavailable())
				.andExpect(jsonPath("$.status").value("DOWN"))
				.andExpect(jsonPath("$.service").value("andesstay-ms-kafka-admin"))
				.andExpect(jsonPath("$.kafka").value("DISCONNECTED"))
				.andExpect(jsonPath("$.error").doesNotExist())
				.andExpect(content().string(not(containsString("cluster timed out"))));
	}
}
