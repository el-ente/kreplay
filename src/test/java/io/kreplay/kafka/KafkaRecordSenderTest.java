package io.kreplay.kafka;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.List;
import java.util.Properties;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.errors.NotLeaderOrFollowerException;
import org.apache.kafka.common.errors.RecordTooLargeException;
import org.apache.kafka.common.errors.SaslAuthenticationException;
import org.apache.kafka.common.errors.TopicAuthorizationException;
import org.junit.jupiter.api.Test;

class KafkaRecordSenderTest {
  @Test
  void treatsOnlyUnrecoverableErrorsAsFatal() {
    assertThat(KafkaRecordSender.isFatal(new SaslAuthenticationException("bad password"))).isTrue();
    assertThat(KafkaRecordSender.isFatal(new TopicAuthorizationException("no write"))).isTrue();
    assertThat(KafkaRecordSender.isFatal(new RecordTooLargeException("big"))).isFalse();
    assertThat(KafkaRecordSender.isFatal(new NotLeaderOrFollowerException("moved"))).isFalse();
  }

  @Test
  void appliesReplayDefaultsButKeepsUserSettings() {
    Properties user = new Properties();
    user.put(ProducerConfig.ACKS_CONFIG, "1");
    user.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "com.example.Ignored");
    Properties props = KafkaRecordSender.withDefaults(user);
    assertThat(props.getProperty(ProducerConfig.LINGER_MS_CONFIG)).isEqualTo("0");
    assertThat(props.getProperty(ProducerConfig.ACKS_CONFIG)).isEqualTo("1");
    assertThat(props.getProperty(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG))
        .endsWith("ByteArraySerializer");
  }

  @Test
  void rejectsAWarmUpTopicThatIsAlsoATarget() {
    Properties props = new Properties();
    props.put("bootstrap.servers", "localhost:1");
    assertThatThrownBy(
            () ->
                new KafkaRecordSender(
                    props,
                    List.of("orders-test", "payments-test"),
                    KafkaRecordSender.Partitioning.KEY,
                    KafkaRecordSender.TimestampMode.REPLAY,
                    true,
                    "run",
                    "payments-test",
                    10))
        .isInstanceOf(IllegalArgumentException.class)
        .hasMessageContaining("warm-up topic");
  }
}
