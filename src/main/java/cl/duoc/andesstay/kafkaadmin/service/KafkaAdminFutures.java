package cl.duoc.andesstay.kafkaadmin.service;

import java.net.ConnectException;
import java.net.NoRouteToHostException;
import java.net.SocketTimeoutException;
import java.net.UnknownHostException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.errors.BrokerNotAvailableException;
import org.apache.kafka.common.errors.DisconnectException;
import org.apache.kafka.common.errors.GroupIdNotFoundException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.NetworkException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;

final class KafkaAdminFutures {

	enum Target {
		TOPIC,
		GROUP
	}

	private static final long TIMEOUT_SECONDS = 15;

	private KafkaAdminFutures() {
	}

	static <T> T await(KafkaFuture<T> future, Target target, String name) {
		try {
			return future.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
		}
		catch (InterruptedException failure) {
			Thread.currentThread().interrupt();
			throw new KafkaUnavailableException(failure);
		}
		catch (TimeoutException failure) {
			throw new KafkaUnavailableException(failure);
		}
		catch (ExecutionException failure) {
			throw mapFailure(failure, target, name);
		}
	}

	private static RuntimeException mapFailure(Throwable failure, Target target, String name) {
		Throwable cause = unwrap(failure);
		if (target == Target.TOPIC && cause instanceof UnknownTopicOrPartitionException) {
			return new ResourceNotFoundException("topic not found: " + name);
		}
		if (target == Target.GROUP && (cause instanceof GroupIdNotFoundException
				|| hasCause(failure, GroupIdNotFoundException.class))) {
			return new ResourceNotFoundException("consumer group not found: " + name);
		}
		if (target == Target.TOPIC
				&& (cause instanceof InvalidTopicException || hasCause(failure, InvalidTopicException.class))) {
			return new IllegalArgumentException("invalid topic name");
		}
		if (isClientUnavailable(failure)) {
			return new KafkaUnavailableException(failure);
		}
		return new IllegalStateException("kafka admin request failed", failure);
	}

	private static boolean hasCause(Throwable failure, Class<? extends Throwable> type) {
		Throwable current = failure;
		while (current != null) {
			if (type.isInstance(current)) {
				return true;
			}
			Throwable next = current.getCause();
			if (next == current) {
				return false;
			}
			current = next;
		}
		return false;
	}

	private static boolean isClientUnavailable(Throwable failure) {
		Throwable current = failure;
		while (current != null) {
			if (current instanceof TimeoutException
					|| current instanceof InterruptedException
					|| current instanceof ConnectException
					|| current instanceof UnknownHostException
					|| current instanceof NoRouteToHostException
					|| current instanceof SocketTimeoutException
					|| current instanceof DisconnectException
					|| current instanceof NetworkException
					|| current instanceof BrokerNotAvailableException
					|| current instanceof org.apache.kafka.common.errors.TimeoutException) {
				return true;
			}
			Throwable next = current.getCause();
			if (next == current) {
				return false;
			}
			current = next;
		}
		return false;
	}

	private static Throwable unwrap(Throwable failure) {
		Throwable current = failure;
		while (current.getCause() != null
				&& (current instanceof ExecutionException || current instanceof java.util.concurrent.CompletionException)) {
			current = current.getCause();
		}
		return current;
	}
}
