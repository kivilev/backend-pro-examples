package ru.backendpro.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Пост «Outbox: одно событие пришло дважды». Outbox доставляет «хотя бы один раз», дубли отсекает
 * получатель по id события.
 */
class DuplicatesTest extends IntegrationTest {

  private static final AtomicLong IDS = new AtomicLong(3000);

  @Autowired DeliveryService delivery;
  @Autowired ShipmentRepository shipments;
  @Autowired ProcessedEventRepository processed;
  @Autowired CheckoutService checkout;
  @Autowired OutboxRelay relay;
  @Autowired CrashSwitch crash;
  @Autowired JdbcTemplate jdbc;

  @BeforeEach
  void noForeignOutboxRows() {
    // строки других тестов не должны попасть в пачку relay
    jdbc.update("update outbox set published_at = now() where published_at is null");
  }

  @AfterEach
  void disarm() {
    crash.disarm();
  }

  @Test
  void problem_duplicateDelivered_twoShipments() {
    long order = IDS.incrementAndGet();
    UUID event = UUID.randomUUID();

    delivery.handleNaive(event, order);
    delivery.handleNaive(event, order); // то же событие второй раз

    assertThat(shipments.countByOrderId(order)).as("две доставки на один заказ").isEqualTo(2);
  }

  @Test
  void fix_processedEventInSameTransaction_oneShipment() {
    long order = IDS.incrementAndGet();
    UUID event = UUID.randomUUID();

    assertThat(delivery.handle(event, order)).isTrue();
    assertThat(delivery.handle(event, order)).as("повтор отсечён").isFalse();

    assertThat(shipments.countByOrderId(order)).isEqualTo(1);
  }

  @Test
  void fix_twoDuplicatesAtOnce_oneShipment() throws Exception {
    long order = IDS.incrementAndGet();
    UUID event = UUID.randomUUID();
    var start = new CyclicBarrier(2);
    Callable<Boolean> handleTogether =
        () -> {
          start.await();
          return delivery.handle(event, order);
        };

    try (var pool = Executors.newFixedThreadPool(2)) {
      var a = pool.submit(handleTogether);
      var b = pool.submit(handleTogether);
      assertThat(List.of(a.get(), b.get())).as("обработал только один").containsOnlyOnce(true);
    }
    assertThat(shipments.countByOrderId(order)).isEqualTo(1);
  }

  @Test
  void fix_crashAfterShipment_retryProcessesOnce() {
    long order = IDS.incrementAndGet();
    UUID event = UUID.randomUUID();

    crash.arm();
    assertThatThrownBy(() -> delivery.handle(event, order)).hasMessageContaining("before commit");
    crash.disarm();

    assertThat(processed.existsById(event)).as("отметка откатилась вместе с доставкой").isFalse();
    assertThat(delivery.handle(event, order)).as("повтор обработал событие").isTrue();
    assertThat(shipments.countByOrderId(order)).isEqualTo(1);
  }

  @Test
  void pitfall_markInSeparateTransaction_crashLosesEvent() {
    long order = IDS.incrementAndGet();
    UUID event = UUID.randomUUID();

    crash.arm();
    assertThatThrownBy(() -> delivery.handleMarkFirst(event, order))
        .hasMessageContaining("before commit");
    crash.disarm();
    delivery.handleMarkFirst(event, order); // повтор

    assertThat(processed.existsById(event)).as("событие считается обработанным").isTrue();
    assertThat(shipments.countByOrderId(order)).as("а доставки нет").isZero();
  }

  @Test
  void endToEnd_relayDuplicate_listenerCreatesOneShipment() {
    long order = IDS.incrementAndGet();
    checkout.checkoutWithOutbox(new Order(order));

    crash.arm();
    assertThatThrownBy(() -> relay.publishOutbox()).hasMessageContaining("before publishedAt");
    crash.disarm();
    relay.publishOutbox(); // "рестарт"

    assertThat(eventsFor(order)).as("в Kafka одно событие дважды").hasSize(2);
    awaitDeliveryCaughtUp();
    assertThat(shipments.countByOrderId(order)).as("доставка одна").isEqualTo(1);
  }

  /** Ждём, пока группа delivery закоммитит оффсеты до конца топика: оба сообщения прочитаны. */
  private static void awaitDeliveryCaughtUp() {
    Map<String, Object> cfg =
        Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers());
    try (Admin admin = Admin.create(cfg)) {
      await().atMost(Duration.ofSeconds(30)).until(() -> deliveryLag(admin) == 0);
    }
  }

  private static long deliveryLag(Admin admin) throws Exception {
    var topic =
        admin
            .describeTopics(List.of(CheckoutService.TOPIC))
            .allTopicNames()
            .get()
            .get(CheckoutService.TOPIC);
    Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
    topic
        .partitions()
        .forEach(p ->
            latest.put(
                new TopicPartition(CheckoutService.TOPIC, p.partition()), OffsetSpec.latest()));
    var end = admin.listOffsets(latest).all().get();
    Map<TopicPartition, OffsetAndMetadata> committed =
        admin.listConsumerGroupOffsets("delivery").partitionsToOffsetAndMetadata().get();
    long lag = 0;
    for (var e : end.entrySet()) {
      OffsetAndMetadata c = committed.get(e.getKey());
      lag += e.getValue().offset() - (c == null ? 0 : c.offset());
    }
    return lag;
  }
}
