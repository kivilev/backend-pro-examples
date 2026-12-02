package ru.backendpro.outbox;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import org.springframework.stereotype.Component;

/**
 * Имитация медленной отправки: первый воркер, дошедший до отправки, замирает с уже заблокированной
 * строкой, пока тест его не отпустит. Так гонка воспроизводится каждый раз, а не «иногда». В проде
 * такого класса нет, он нужен только тестам.
 */
@Component
public class RelayPause {

  private final AtomicBoolean armed = new AtomicBoolean();
  private volatile CountDownLatch held = new CountDownLatch(0);
  private volatile CountDownLatch released = new CountDownLatch(0);
  private volatile boolean failAfterRelease;

  /** Следующий воркер замрёт перед отправкой; {@code fail} - после паузы отправка упадёт. */
  public void arm(boolean fail) {
    held = new CountDownLatch(1);
    released = new CountDownLatch(1);
    failAfterRelease = fail;
    armed.set(true);
  }

  /** Ждём, пока воркер замрёт. */
  public void awaitHeld() throws InterruptedException {
    if (!held.await(10, TimeUnit.SECONDS)) {
      throw new IllegalStateException("worker did not reach send");
    }
  }

  /** Отпускаем замершего воркера и снимаем паузу, если до неё никто не дошёл. */
  public void release() {
    armed.set(false);
    released.countDown();
  }

  void beforeSend() {
    if (!armed.compareAndSet(true, false)) {
      return;
    }
    held.countDown();
    try {
      if (!released.await(10, TimeUnit.SECONDS)) {
        throw new IllegalStateException("test did not release the worker");
      }
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException(e);
    }
    if (failAfterRelease) {
      throw new IllegalStateException("simulated send failure");
    }
  }
}
