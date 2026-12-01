package ru.backendpro.outbox;

import org.springframework.data.jpa.repository.JpaRepository;

/** Репозиторий заказов. */
public interface OrderRepository extends JpaRepository<Order, Long> {}
