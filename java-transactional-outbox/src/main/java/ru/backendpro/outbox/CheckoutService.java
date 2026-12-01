package ru.backendpro.outbox;

import org.springframework.context.ApplicationEventPublisher;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Три способа оформить заказ и сообщить о нём в Kafka. Кейсы 1 и 2 показывают, как теряется
 * согласованность, кейс 3 - Transactional Outbox.
 */
@Service
public class CheckoutService {

  public static final String TOPIC = "orders";

  private final OrderRepository orderRepository;
  private final OutboxRepository outboxRepository;
  private final KafkaTemplate<String, String> kafkaTemplate;
  private final ApplicationEventPublisher events;
  private final CrashSwitch crash;

  public CheckoutService(
      OrderRepository orderRepository,
      OutboxRepository outboxRepository,
      KafkaTemplate<String, String> kafkaTemplate,
      ApplicationEventPublisher events,
      CrashSwitch crash) {
    this.orderRepository = orderRepository;
    this.outboxRepository = outboxRepository;
    this.kafkaTemplate = kafkaTemplate;
    this.events = events;
    this.crash = crash;
  }

  /**
   * Кейс 1. Отправка в Kafka внутри транзакции базы. Kafka в транзакцию не входит: если коммит
   * упадёт, событие уже ушло.
   */
  @Transactional
  public void checkoutNaive(Order order) {
    orderRepository.save(order);
    kafkaTemplate.send(TOPIC, order.getId().toString(), toJson(order.getId())).join();
    crash.maybeCrash("checkout: after send, before commit");
  }

  /**
   * Кейс 2. Событие уходит в {@link OrderCreatedListener} только после коммита. Если сервис упадёт
   * между коммитом и отправкой, событие потеряется.
   */
  @Transactional
  public void checkoutWithListener(Order order) {
    orderRepository.save(order);
    events.publishEvent(new OrderCreated(order.getId()));
  }

  /** Кейс 3. Заказ и событие в одной транзакции. В Kafka событие отправит {@link OutboxRelay}. */
  @Transactional
  public void checkoutWithOutbox(Order order) {
    orderRepository.save(order);
    outboxRepository.save(new OutboxEvent("OrderCreated", order.getId(), toJson(order.getId())));
  }

  static String toJson(Long orderId) {
    return "{\"orderId\":" + orderId + "}";
  }
}
