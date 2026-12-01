package ru.backendpro.outbox;

import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;

/** Репозиторий outbox. */
public interface OutboxRepository extends JpaRepository<OutboxEvent, Long> {

  List<OutboxEvent> findTop100ByPublishedAtIsNullOrderByIdAsc();

  long countByPublishedAtIsNull();
}
