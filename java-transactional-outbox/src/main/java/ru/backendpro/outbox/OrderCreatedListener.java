package ru.backendpro.outbox;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionalEventListener;

/** Кейс 2: слушатель вызывается после коммита (фаза по умолчанию AFTER_COMMIT). */
@Component
public class OrderCreatedListener {

  private final KafkaTemplate<String, String> kafkaTemplate;
  private final CrashSwitch crash;

  public OrderCreatedListener(KafkaTemplate<String, String> kafkaTemplate, CrashSwitch crash) {
    this.kafkaTemplate = kafkaTemplate;
    this.crash = crash;
  }

  @TransactionalEventListener
  public void onOrderCreated(OrderCreated event) {
    crash.maybeCrash("listener: before send");
    kafkaTemplate
        .send(
            CheckoutService.TOPIC,
            event.orderId().toString(),
            CheckoutService.toJson(event.orderId()))
        .join();
  }
}
