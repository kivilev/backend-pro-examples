package ru.backendpro.outbox;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/** Доставка заказа. В жизни это другой сервис со своей базой, в примере - та же база. */
@Entity
@Table(name = "shipments")
public class Shipment {

  @Id
  @GeneratedValue(strategy = GenerationType.IDENTITY)
  private Long id;

  @Column(nullable = false)
  private Long orderId;

  protected Shipment() {}

  public Shipment(Long orderId) {
    this.orderId = orderId;
  }
}
