package ru.backendpro.outbox;

import org.springframework.stereotype.Component;

/**
 * Имитация падения сервиса в нужной точке. В проде такого класса нет: он нужен только тестам, чтобы
 * показать, что происходит при падении между двумя шагами.
 */
@Component
public class CrashSwitch {

  private volatile boolean armed;

  public void arm() {
    armed = true;
  }

  public void disarm() {
    armed = false;
  }

  void maybeCrash(String where) {
    if (armed) {
      throw new IllegalStateException("simulated crash: " + where);
    }
  }
}
