package ru.backendpro.outbox;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import java.time.Instant;
import java.util.UUID;

/** Строка таблицы outbox: событие, которое ещё нужно отправить в Kafka. */
@Entity
@Table(name = "outbox")
public class OutboxEvent {

  @Id
  @GeneratedValue(strategy = GenerationType.IDENTITY)
  private Long id;

  @Column(nullable = false, unique = true)
  private UUID eventId;

  @Column(nullable = false)
  private String eventType;

  @Column(nullable = false)
  private Long aggregateId;

  @Column(nullable = false, columnDefinition = "text")
  private String payload;

  private Instant publishedAt;

  protected OutboxEvent() {}

  public OutboxEvent(String eventType, Long aggregateId, String payload) {
    this.eventId = UUID.randomUUID();
    this.eventType = eventType;
    this.aggregateId = aggregateId;
    this.payload = payload;
  }

  public Long getId() {
    return id;
  }

  public UUID getEventId() {
    return eventId;
  }

  public String getEventType() {
    return eventType;
  }

  public Long getAggregateId() {
    return aggregateId;
  }

  public String getPayload() {
    return payload;
  }

  public Instant getPublishedAt() {
    return publishedAt;
  }

  public void setPublishedAt(Instant publishedAt) {
    this.publishedAt = publishedAt;
  }
}
