package ru.backendpro.outbox;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.jdbc.core.JdbcTemplate;

/**
 * Пост «Outbox: оплачен пришёл раньше создан». Два воркера: A замирает с заблокированной строкой
 * ({@link RelayPause}), B в это время делает свой проход.
 */
class OrderingTest extends IntegrationTest {

  private static final AtomicLong IDS = new AtomicLong(2000);

  @Autowired ConcurrentOutboxRelay relay;
  @Autowired OutboxRepository outbox;
  @Autowired RelayPause pause;
  @Autowired JdbcTemplate jdbc;

  private long order;

  @BeforeEach
  void twoEventsOfOneOrder() {
    // строки других тестов не должны попасть в пачку
    jdbc.update("update outbox set published_at = now() where published_at is null");
    order = IDS.addAndGet(2); // чётный: для варианта 2
    outbox.save(new OutboxEvent("OrderCreated", order, "OrderCreated"));
    outbox.save(new OutboxEvent("OrderPaid", order, "OrderPaid"));
  }

  @AfterEach
  void releasePause() {
    pause.release();
  }

  @Test
  void problem_skipLockedTwoWorkers_paidBeforeCreated() throws Exception {
    pause.arm(false);
    var workerA = CompletableFuture.supplyAsync(() -> relay.publishSkipLocked(1));
    pause.awaitHeld(); // A держит OrderCreated

    assertThat(relay.publishSkipLocked(1)).as("B перепрыгнул и отправил OrderPaid").isEqualTo(1);
    pause.release();
    workerA.join();

    assertThat(eventsFor(order)).containsExactly("OrderPaid", "OrderCreated");
  }

  @Test
  void fix1_singleRelay_secondInstanceWaits() throws Exception {
    pause.arm(false);
    var workerA = CompletableFuture.supplyAsync(() -> relay.publishAsSingleRelay(10));
    pause.awaitHeld();

    assertThat(relay.publishAsSingleRelay(10)).as("блокировка у A, B не отправляет").isZero();
    pause.release();
    workerA.join();

    assertThat(eventsFor(order)).containsExactly("OrderCreated", "OrderPaid");
  }

  @Test
  void fix2_ordersPinnedToWorkers_otherWorkerDoesNotTouchThem() {
    long odd = order + 1;
    outbox.save(new OutboxEvent("OrderCreated", odd, "OrderCreated"));

    assertThat(relay.publishOwnShare(1, 2, 10)).as("воркер 1 взял только нечётный заказ").isOne();
    assertThat(eventsFor(order)).as("чётный заказ воркер 1 не трогал").isEmpty();

    relay.publishOwnShare(0, 2, 10);
    assertThat(eventsFor(order)).containsExactly("OrderCreated", "OrderPaid");
  }

  @Test
  void fix3_doNotOvertakeOwnOrder_paidWaitsForCreated() throws Exception {
    pause.arm(false);
    var workerA = CompletableFuture.supplyAsync(() -> relay.publishInOrder(1));
    pause.awaitHeld();

    assertThat(relay.publishInOrder(1))
        .as("B не берёт OrderPaid, пока Created не отправлен")
        .isZero();
    pause.release();
    workerA.join();
    relay.publishInOrder(1);

    assertThat(eventsFor(order)).containsExactly("OrderCreated", "OrderPaid");
  }

  @Test
  void fix3_sendFailed_nextWorkerRetriesCreatedNotPaid() throws Exception {
    pause.arm(true);
    var workerA = CompletableFuture.supplyAsync(() -> relay.publishInOrder(1));
    pause.awaitHeld();
    pause.release();
    assertThatThrownBy(workerA::join)
        .isInstanceOf(CompletionException.class)
        .hasMessageContaining("send failure");

    relay.publishInOrder(1); // B: снова OrderCreated
    relay.publishInOrder(1); // B: теперь OrderPaid

    assertThat(eventsFor(order)).containsExactly("OrderCreated", "OrderPaid");
  }
}
