package ru.backendpro.outbox;

import static java.nio.charset.StandardCharsets.UTF_8;

import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Строка outbox → сообщение Kafka. Ключ = id заказа (события заказа в одну партицию), в заголовках
 * id и тип события. По id события получатель отсекает дубли.
 */
final class OutboxMessages {

  static final String EVENT_ID_HEADER = "event-id";
  static final String EVENT_TYPE_HEADER = "event-type";

  private OutboxMessages() {}

  static ProducerRecord<String, String> toRecord(OutboxEvent e) {
    var record =
        new ProducerRecord<>(CheckoutService.TOPIC, e.getAggregateId().toString(), e.getPayload());
    record.headers().add(EVENT_ID_HEADER, e.getEventId().toString().getBytes(UTF_8));
    record.headers().add(EVENT_TYPE_HEADER, e.getEventType().getBytes(UTF_8));
    return record;
  }
}
