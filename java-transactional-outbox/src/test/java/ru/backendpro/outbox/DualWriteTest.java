package ru.backendpro.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

/**
 * Каждый тест - кейс из поста. Падение сервиса имитирует {@link CrashSwitch}. База и Kafka
 * настоящие, в Docker (Testcontainers).
 */
@SpringBootTest(
    properties = {
      // шедулер relay не мешает: тесты вызывают publishOutbox() сами
      "outbox.relay.initial-delay-ms=3600000",
      "outbox.relay.delay-ms=3600000"
    })
class DualWriteTest {

  @ServiceConnection
  static PostgreSQLContainer postgres = new PostgreSQLContainer("postgres:18-alpine");

  @ServiceConnection static KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0");

  // Singleton containers: живут до конца JVM, поэтому Spring-контекст закрывается раньше них и
  // Kafka-продюсер не ждёт исчезнувший брокер. Удаляет контейнеры Testcontainers (Ryuk).
  static {
    postgres.start();
    kafka.start();
  }

  private static final AtomicLong IDS = new AtomicLong(1000);

  @Autowired CheckoutService checkout;
  @Autowired OutboxRelay relay;
  @Autowired OrderRepository orders;
  @Autowired OutboxRepository outbox;
  @Autowired CrashSwitch crash;
  @Autowired TransactionTemplate tx;

  @AfterEach
  void disarm() {
    crash.disarm();
  }

  @Test
  void case1_sendInsideTransaction_eventWithoutOrder() {
    long id = IDS.incrementAndGet();
    crash.arm();

    assertThatThrownBy(() -> checkout.checkoutNaive(new Order(id)))
        .hasMessageContaining("before commit");

    assertThat(orders.existsById(id)).as("заказ откатился").isFalse();
    assertThat(eventsFor(id)).as("а событие в Kafka уже есть").hasSize(1);
  }

  @Test
  void case2_listenerAfterCommit_works() {
    long id = IDS.incrementAndGet();

    checkout.checkoutWithListener(new Order(id));

    assertThat(orders.existsById(id)).isTrue();
    assertThat(eventsFor(id)).hasSize(1);
  }

  @Test
  void case2_crashBetweenCommitAndSend_eventLostAndCallerSeesSuccess() {
    long id = IDS.incrementAndGet();
    crash.arm();

    // исключение из AFTER_COMMIT-слушателя до вызывающего метода не доходит, Spring его логирует
    checkout.checkoutWithListener(new Order(id));

    assertThat(orders.existsById(id)).as("заказ закоммичен").isTrue();
    assertThat(eventsFor(id)).as("события нет").isEmpty();
  }

  @Test
  void case3_outboxRollback_noOrderNoEvent() {
    long id = IDS.incrementAndGet();
    long outboxBefore = outbox.count();

    assertThatThrownBy(() -> checkoutWithOutboxThenFail(id))
        .isInstanceOf(IllegalStateException.class);

    assertThat(orders.existsById(id)).isFalse();
    assertThat(outbox.count()).isEqualTo(outboxBefore);
  }

  @Test
  void case3_outboxRelay_publishesAndMarks() {
    long id = IDS.incrementAndGet();

    checkout.checkoutWithOutbox(new Order(id));
    relay.publishOutbox();

    assertThat(eventsFor(id)).hasSize(1);
    assertThat(outbox.countByPublishedAtIsNull()).isZero();
  }

  @Test
  void case3_relayCrashAfterSend_duplicateOnRestart() {
    long id = IDS.incrementAndGet();
    checkout.checkoutWithOutbox(new Order(id));

    crash.arm();
    assertThatThrownBy(() -> relay.publishOutbox()).hasMessageContaining("before publishedAt");
    crash.disarm();
    relay.publishOutbox(); // "рестарт"

    assertThat(eventsFor(id)).as("одно событие ушло дважды").hasSize(2);
    assertThat(outbox.countByPublishedAtIsNull()).isZero();
  }

  private void checkoutWithOutboxThenFail(long id) {
    tx.executeWithoutResult(status -> {
      checkout.checkoutWithOutbox(new Order(id)); // вложенный вызов присоединяется к транзакции
      throw new IllegalStateException("rollback");
    });
  }

  /**
   * Все события заказа в топике. Читаем партиции напрямую (assign, без consumer group) от начала до
   * конечного оффсета: send в коде ждёт ack брокера, поэтому всё отправленное уже лежит до этого
   * оффсета, и пустой результат означает «события нет», а не «не успели прочитать».
   */
  private List<String> eventsFor(long orderId) {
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
