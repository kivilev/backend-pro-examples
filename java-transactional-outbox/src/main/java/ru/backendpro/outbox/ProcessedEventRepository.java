package ru.backendpro.outbox;

import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

/** Обработанные события. */
public interface ProcessedEventRepository extends JpaRepository<ProcessedEvent, UUID> {

  /** 1 - событие новое, 0 - уже обрабатывали: повтор упирается в первичный ключ. */
  @Modifying
  @Query(
      value =
          """
          insert into processed_events (event_id, processed_at)
          values (:eventId, now())
          on conflict do nothing\
          """,
      nativeQuery = true)
  int markProcessed(@Param("eventId") UUID eventId);
}
