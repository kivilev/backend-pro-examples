package ru.backendpro.outbox;

import java.time.Instant;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

/**
 * Relay на шедулере (polling): забирает неотправленные строки outbox, шлёт в Kafka и помечает их
 * отправленными только после подтверждения от брокера. Упрощено для примера: один воркер, пачка до
 * 100 событий в одной транзакции.
 */
@Component
public class OutboxRelay {

  private final OutboxRepository outboxRepository;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final CrashSwitch crash;

  public OutboxRelay(
      OutboxRepository outboxRepository,
      KafkaTemplate<String, String> kafkaTemplate,
      CrashSwitch crash) {
    this.outboxRepository = outboxRepository;
    this.kafkaTemplate = kafkaTemplate;
    this.crash = crash;
  }

  @Scheduled(
      initialDelayString = "${outbox.relay.initial-delay-ms:1000}",
      fixedDelayString = "${outbox.relay.delay-ms:1000}")
  @Transactional
  public void publishOutbox() {
    for (OutboxEvent e : outboxRepository.findTop100ByPublishedAtIsNullOrderByIdAsc()) {
      kafkaTemplate
          .send(CheckoutService.TOPIC, e.getAggregateId().toString(), e.getPayload())
          .join(); // ждём ack брокера
      crash.maybeCrash("relay: after send, before publishedAt");
      e.setPublishedAt(Instant.now());
    }
  }
}
