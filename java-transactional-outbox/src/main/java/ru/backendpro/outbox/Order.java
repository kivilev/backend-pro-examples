package ru.backendpro.outbox;

import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

/** Заказ. Таблица называется orders: order зарезервированное слово SQL. */
@Entity
@Table(name = "orders")
public class Order {

  @Id private Long id;

  protected Order() {}

  public Order(Long id) {
    this.id = id;
  }

  public Long getId() {
    return id;
  }
}
