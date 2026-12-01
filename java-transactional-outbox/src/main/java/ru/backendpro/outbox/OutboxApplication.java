package ru.backendpro.outbox;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Пример к серии постов про dual write и Transactional Outbox. */
@SpringBootApplication
@EnableScheduling
public class OutboxApplication {

  public static void main(String[] args) {
    SpringApplication.run(OutboxApplication.class, args);
  }
}
