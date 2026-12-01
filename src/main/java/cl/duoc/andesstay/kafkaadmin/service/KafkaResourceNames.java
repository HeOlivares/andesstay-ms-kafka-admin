package cl.duoc.andesstay.kafkaadmin.service;

import java.util.regex.Pattern;

final class KafkaResourceNames {

	private static final Pattern ALLOWED = Pattern.compile("[a-zA-Z0-9._-]+");

	private KafkaResourceNames() {
	}

	static void requireValid(String name) {
		if (name == null || name.isBlank()) {
			throw new IllegalArgumentException("name must not be blank");
		}
		if (".".equals(name) || "..".equals(name)) {
			throw new IllegalArgumentException("name must not be '.' or '..'");
		}
		if (name.length() > 249) {
			throw new IllegalArgumentException("name must be at most 249 characters");
		}
		if (!ALLOWED.matcher(name).matches()) {
			throw new IllegalArgumentException("name must contain only letters, digits, '.', '_' or '-'");
		}
	}
}
