package ru.backendpro.outbox;

import org.springframework.data.jpa.repository.JpaRepository;

/** Репозиторий доставок. */
public interface ShipmentRepository extends JpaRepository<Shipment, Long> {

  long countByOrderId(Long orderId);
}
