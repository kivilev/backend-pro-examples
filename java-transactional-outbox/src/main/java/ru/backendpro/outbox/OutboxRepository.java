package ru.backendpro.outbox;

import java.util.List;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

/** Репозиторий outbox. */
public interface OutboxRepository extends JpaRepository<OutboxEvent, Long> {

  List<OutboxEvent> findTop100ByPublishedAtIsNullOrderByIdAsc();

  long countByPublishedAtIsNull();

  /** Пачка для нескольких воркеров: чужие заблокированные строки пропускаем. Порядок не держит. */
  @Query(
      value =
          """
          select * from outbox
           where published_at is null
           order by id
           limit :limit
             for update skip locked\
          """,
      nativeQuery = true)
  List<OutboxEvent> lockNextBatch(@Param("limit") int limit);

  /** Вариант 1: relay работает, только если взял блокировку. Отпускается на коммите. */
  @Query(value = "select pg_try_advisory_xact_lock(777)", nativeQuery = true)
  boolean tryRelayLock();

  /** Вариант 2: воркер берёт только свои заказы. */
  @Query(
      value =
          """
          select * from outbox
           where published_at is null
             and aggregate_id % :workers = :worker
           order by id
           limit :limit
             for update skip locked\
          """,
      nativeQuery = true)
  List<OutboxEvent> lockOwnShare(
      @Param("worker") int worker, @Param("workers") int workers, @Param("limit") int limit);

  /** Вариант 3: не берём событие, пока у заказа есть более раннее неотправленное. */
  @Query(
      value =
          """
          select o.* from outbox o
           where o.published_at is null
             and not exists (select 1 from outbox p
                              where p.aggregate_id = o.aggregate_id
                                and p.published_at is null
                                and p.id < o.id)
           order by o.id
           limit :limit
             for update skip locked\
          """,
      nativeQuery = true)
  List<OutboxEvent> lockNextBatchInOrder(@Param("limit") int limit);
}
