package cl.duoc.andesstay.kafkaadmin.web;

import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api")
public class HealthController {

	private final AdminClient adminClient;

	public HealthController(AdminClient adminClient) {
		this.adminClient = adminClient;
	}

	@GetMapping("/health")
	public ResponseEntity<Map<String, Object>> health() {
		boolean kafkaConnected = false;
		try {
			adminClient.describeCluster().clusterId().get(3, TimeUnit.SECONDS);
			kafkaConnected = true;
		}
		catch (InterruptedException failure) {
			Thread.currentThread().interrupt();
		}
		catch (Exception failure) {
			kafkaConnected = false;
		}
		Map<String, Object> body = Map.of(
				"status", kafkaConnected ? "UP" : "DOWN",
				"service", "andesstay-ms-kafka-admin",
				"kafka", kafkaConnected ? "CONNECTED" : "DISCONNECTED");
		HttpStatus status = kafkaConnected ? HttpStatus.OK : HttpStatus.SERVICE_UNAVAILABLE;
		return ResponseEntity.status(status).body(body);
	}
}
