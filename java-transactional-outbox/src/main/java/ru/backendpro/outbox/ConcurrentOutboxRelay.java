package ru.backendpro.outbox;

import java.time.Instant;
import java.util.List;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Relay, когда сервис запущен в нескольких экземплярах и шедулер работает в каждом. Методы - один
 * проход шедулера для разных способов выбрать строки; отправка у всех одинаковая. В реальном
 * сервисе выбирают один способ и вешают на него {@code @Scheduled}, как в {@link OutboxRelay}.
 */
@Component
public class ConcurrentOutboxRelay {

  private final OutboxRepository outboxRepository;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final RelayPause pause;

  public ConcurrentOutboxRelay(
      OutboxRepository outboxRepository,
      KafkaTemplate<String, String> kafkaTemplate,
      RelayPause pause) {
    this.outboxRepository = outboxRepository;
    this.kafkaTemplate = kafkaTemplate;
    this.pause = pause;
  }

  /**
   * Только SKIP LOCKED: воркеры не дерутся за строки, но события заказа могут обогнать друг друга.
   */
  @Transactional
  public int publishSkipLocked(int limit) {
    return send(outboxRepository.lockNextBatch(limit));
  }

  /** Вариант 1: отправляет только тот экземпляр, который взял блокировку. */
  @Transactional
  public int publishAsSingleRelay(int limit) {
    if (!outboxRepository.tryRelayLock()) {
      return 0; // relay сейчас другой экземпляр
    }
    return send(outboxRepository.lockNextBatch(limit));
  }

  /** Вариант 2: заказы закреплены за воркерами. */
  @Transactional
  public int publishOwnShare(int worker, int workers, int limit) {
    return send(outboxRepository.lockOwnShare(worker, workers, limit));
  }

  /** Вариант 3: не обгоняем свой заказ. */
  @Transactional
  public int publishInOrder(int limit) {
    return send(outboxRepository.lockNextBatchInOrder(limit));
  }

  private int send(List<OutboxEvent> batch) {
    for (OutboxEvent e : batch) {
      pause.beforeSend();
      kafkaTemplate
          .send(CheckoutService.TOPIC, e.getAggregateId().toString(), e.getPayload())
          .join(); // ждём ack брокера
      e.setPublishedAt(Instant.now());
    }
    return batch.size();
  }
}
