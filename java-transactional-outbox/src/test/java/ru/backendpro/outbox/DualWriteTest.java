package ru.backendpro.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.transaction.support.TransactionTemplate;

/** Каждый тест - кейс из поста про dual write. Падение сервиса имитирует {@link CrashSwitch}. */
class DualWriteTest extends IntegrationTest {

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
}
