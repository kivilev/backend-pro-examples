package ru.backendpro.outbox;

/** Событие «заказ создан». */
public record OrderCreated(Long orderId) {}
