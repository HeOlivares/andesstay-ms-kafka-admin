package cl.duoc.andesstay.kafkaadmin.web;

import cl.duoc.andesstay.kafkaadmin.dto.CreateTopicRequest;
import cl.duoc.andesstay.kafkaadmin.service.KafkaTopicService;
import jakarta.validation.Valid;
import java.util.List;
import java.util.Map;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.ResponseStatus;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/topics")
public class TopicController {

	private final KafkaTopicService kafkaTopicService;

	public TopicController(KafkaTopicService kafkaTopicService) {
		this.kafkaTopicService = kafkaTopicService;
	}

	@PostMapping
	@ResponseStatus(HttpStatus.CREATED)
	public Map<String, Object> create(@Valid @RequestBody CreateTopicRequest request) {
		return kafkaTopicService.createTopic(request);
	}

	@GetMapping
	public List<Map<String, Object>> list() {
		return kafkaTopicService.listTopics();
	}

	@GetMapping("/{name:.+}")
	public Map<String, Object> describe(@PathVariable String name) {
		return kafkaTopicService.describeTopic(name);
	}

	@DeleteMapping("/{name:.+}")
	@ResponseStatus(HttpStatus.NO_CONTENT)
	public void delete(@PathVariable String name) {
		kafkaTopicService.deleteTopic(name);
	}
}
