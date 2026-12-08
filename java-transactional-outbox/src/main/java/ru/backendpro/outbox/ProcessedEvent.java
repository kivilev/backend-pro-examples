package ru.backendpro.outbox;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/** Событие, которое сервис доставки уже обработал. Первичный ключ = id события. */
@Entity
@Table(name = "processed_events")
public class ProcessedEvent {

  @Id private UUID eventId;

  @Column(nullable = false)
  private Instant processedAt;

  protected ProcessedEvent() {}
}
