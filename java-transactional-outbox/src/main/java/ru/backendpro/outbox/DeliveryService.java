package ru.backendpro.outbox;

import java.util.UUID;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.transaction.support.TransactionTemplate;

/**
 * Получатель события OrderCreated: создаёт доставку. Outbox гарантирует «хотя бы один раз», поэтому
 * одно и то же событие может прийти дважды.
 */
@Service
public class DeliveryService {

  private final ShipmentRepository shipments;
  private final ProcessedEventRepository processed;
  private final TransactionTemplate tx;
  private final CrashSwitch crash;

  public DeliveryService(
      ShipmentRepository shipments,
      ProcessedEventRepository processed,
      TransactionTemplate tx,
      CrashSwitch crash) {
    this.shipments = shipments;
    this.processed = processed;
    this.tx = tx;
    this.crash = crash;
  }

  /** Проблема: каждое сообщение создаёт доставку. Пришёл дубль - доставок две. */
  @Transactional
  public void handleNaive(UUID eventId, long orderId) {
    shipments.save(new Shipment(orderId));
  }

  /** Решение: id события и доставка в одной транзакции. Дубль упирается в первичный ключ. */
  @Transactional
  public boolean handle(UUID eventId, long orderId) {
    if (processed.markProcessed(eventId) == 0) {
      return false; // уже обработали
    }
    shipments.save(new Shipment(orderId));
    crash.maybeCrash("delivery: after shipment, before commit");
    return true;
  }

  /**
   * Ошибка: событие отмечено в отдельной транзакции до обработки. Обработка упала - отметка уже
   * закоммичена, и повтор событие пропустит.
   */
  public void handleMarkFirst(UUID eventId, long orderId) {
    Integer fresh = tx.execute(status -> processed.markProcessed(eventId));
    if (fresh == null || fresh == 0) {
      return;
    }
    tx.executeWithoutResult(status -> {
      shipments.save(new Shipment(orderId));
      crash.maybeCrash("delivery: after shipment, before commit");
    });
  }
}
