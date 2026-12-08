package ru.backendpro.outbox;

import static java.nio.charset.StandardCharsets.UTF_8;

import java.util.UUID;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Сервис доставки читает топик заказов. Оффсет Spring Kafka коммитит после выхода из метода (по
 * умолчанию AckMode.BATCH), то есть после коммита транзакции в {@link DeliveryService#handle}.
 * Упали между двумя коммитами - сообщение придёт снова, и его отсечёт processed_events.
 */
@Component
public class DeliveryListener {

  private final DeliveryService delivery;

  public DeliveryListener(DeliveryService delivery) {
    this.delivery = delivery;
  }

  @KafkaListener(topics = CheckoutService.TOPIC, groupId = "delivery")
  public void onOrderEvent(ConsumerRecord<String, String> record) {
    Header id = record.headers().lastHeader(OutboxMessages.EVENT_ID_HEADER);
    Header type = record.headers().lastHeader(OutboxMessages.EVENT_TYPE_HEADER);
    if (id == null || type == null || !"OrderCreated".equals(new String(type.value(), UTF_8))) {
      return; // доставку создаём только по OrderCreated из outbox; кейсы 1-2 шлют без заголовков
    }
    delivery.handle(UUID.fromString(new String(id.value(), UTF_8)), Long.parseLong(record.key()));
  }
}
