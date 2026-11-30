package cl.duoc.andesstay.kafkaadmin.service;

public class KafkaUnavailableException extends RuntimeException {

	public KafkaUnavailableException(Throwable cause) {
		super("kafka is unavailable", cause);
	}
}
