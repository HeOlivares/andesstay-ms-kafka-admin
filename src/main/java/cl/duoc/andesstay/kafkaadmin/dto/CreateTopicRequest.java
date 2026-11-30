package cl.duoc.andesstay.kafkaadmin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;

public record CreateTopicRequest(
		@NotBlank(message = "must not be blank")
		@Size(max = 249, message = "must be at most 249 characters")
		@Pattern(regexp = "[a-zA-Z0-9._-]+", message = "must contain only letters, digits, '.', '_' or '-'")
		@Pattern(regexp = "(?!\\.{1,2}$).*", message = "must not be '.' or '..'")
		String name,
		@NotNull(message = "must not be null")
		@Min(value = 1, message = "must be at least 1")
		Integer partitions,
		@NotNull(message = "must not be null")
		@Min(value = 1, message = "must be at least 1")
		@Max(value = 3, message = "must be at most 3")
		Integer replicationFactor,
		@NotNull(message = "must not be null")
		@Positive(message = "must be positive")
		Long retentionMs,
		@NotBlank(message = "must not be blank")
		@Pattern(regexp = "delete|compact", message = "must be delete or compact")
		String cleanupPolicy) {
}
