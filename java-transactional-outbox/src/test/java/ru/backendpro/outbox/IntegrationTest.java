package ru.backendpro.outbox;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/** Общая база тестов: PostgreSQL и Kafka настоящие, в Docker (Testcontainers). */
@SpringBootTest(
    properties = {
      // шедулер relay не мешает: тесты вызывают relay сами
      "outbox.relay.initial-delay-ms=3600000",
      "outbox.relay.delay-ms=3600000"
    })
abstract class IntegrationTest {

  @ServiceConnection
  static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18-alpine");

  @ServiceConnection static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0");

  // Singleton containers: живут до конца JVM, поэтому Spring-контекст закрывается раньше них и
  // Kafka-продюсер не ждёт исчезнувший брокер. Удаляет контейнеры Testcontainers (Ryuk).
  static {
    postgres.start();
    kafka.start();
  }

  /**
   * Все события заказа в топике. Читаем партиции напрямую (assign, без consumer group) от начала до
   * конечного оффсета: send в коде ждёт ack брокера, поэтому всё отправленное уже лежит до этого
   * оффсета, и пустой результат означает «события нет», а не «не успели прочитать».
   */
  static List<String> eventsFor(long orderId) {
    Map<String, Object> cfg =
        Map.of(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
    List<String> found = new ArrayList<>();
    try (var consumer =
        new KafkaConsumer<>(cfg, new StringDeserializer(), new StringDeserializer())) {
      List<TopicPartition> partitions =
          consumer.partitionsFor(CheckoutService.TOPIC, Duration.ofSeconds(10)).stream()
              .map(p -> new TopicPartition(p.topic(), p.partition()))
              .toList();
      consumer.assign(partitions);
      consumer.seekToBeginning(partitions);
      Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
      while (partitions.stream().anyMatch(p -> consumer.position(p) < end.get(p))) {
        for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(500))) {
          if (Long.toString(orderId).equals(r.key())) {
            found.add(r.value());
          }
        }
      }
    }
    return found;
  }
}
