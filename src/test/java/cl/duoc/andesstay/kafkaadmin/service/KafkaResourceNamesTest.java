package cl.duoc.andesstay.kafkaadmin.service;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class KafkaResourceNamesTest {

	@Test
	void blankNameIsRejected() {
		IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
				() -> KafkaResourceNames.requireValid(""));
		assertEquals("name must not be blank", failure.getMessage());
	}

	@ParameterizedTest
	@ValueSource(strings = {".", ".."})
	void dotNamesAreRejected(String name) {
		IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
				() -> KafkaResourceNames.requireValid(name));
		assertEquals("name must not be '.' or '..'", failure.getMessage());
	}

	@Test
	void longNameIsRejected() {
		IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
				() -> KafkaResourceNames.requireValid("a".repeat(250)));
		assertEquals("name must be at most 249 characters", failure.getMessage());
	}

	@Test
	void illegalCharacterIsRejected() {
		IllegalArgumentException failure = assertThrows(IllegalArgumentException.class,
				() -> KafkaResourceNames.requireValid("bad name"));
		assertEquals("name must contain only letters, digits, '.', '_' or '-'", failure.getMessage());
	}

	@ParameterizedTest
	@ValueSource(strings = {"reservations.events", "reservations.activity", "h05-ok"})
	void postCompatibleNamesAreAccepted(String name) {
		assertDoesNotThrow(() -> KafkaResourceNames.requireValid(name));
	}
}
