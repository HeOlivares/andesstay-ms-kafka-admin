package cl.duoc.andesstay.kafkaadmin.web;

import cl.duoc.andesstay.kafkaadmin.service.KafkaConsumerGroupService;
import java.util.Map;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/consumer-groups")
public class ConsumerGroupController {

	private final KafkaConsumerGroupService kafkaConsumerGroupService;

	public ConsumerGroupController(KafkaConsumerGroupService kafkaConsumerGroupService) {
		this.kafkaConsumerGroupService = kafkaConsumerGroupService;
	}

	@GetMapping("/{groupId:.+}")
	public Map<String, Object> describe(@PathVariable String groupId) {
		return kafkaConsumerGroupService.describeGroup(groupId);
	}
}
