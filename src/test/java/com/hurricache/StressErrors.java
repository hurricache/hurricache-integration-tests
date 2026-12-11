package com.hurricache;

import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;

/**
 * Общие хелперы для стресс-тестов.
 *
 * Параллельные записи в один и тот же ключ могут применяться на сервере
 * вразнобой (естественного порядка отправки нет). Сервер честно отклоняет
 * "позднюю" запись как ABORTED / STALE_WRITE (last-write-wins сохраняет
 * более новую) — это ожидаемое поведение протокола, а не ошибка теста.
 */
public final class StressErrors {

    private StressErrors() {
    }

    /** true, если исключение — ожидаемый STALE_WRITE (ABORTED "arrived too late"). */
    public static boolean isStaleWrite(Throwable ex) {
        Throwable c = (ex instanceof CompletionException || ex instanceof ExecutionException) && ex.getCause() != null
                      ? ex.getCause() : ex;
        return c instanceof StatusRuntimeException sre && sre.getStatus().getCode() == Status.Code.ABORTED;
    }

    /**
     * Оборачивает future так, что STALE_WRITE считается успехом (результат null),
     * а остальные ошибки пробрасываются дальше — allOf().join() валится только
     * на реальных ошибках.
     */
    public static <T> CompletableFuture<T> tolerateStale(CompletableFuture<T> f) {
        return f.handle((res, ex) -> {
            if (ex == null) {
                return res;
            }
            if (isStaleWrite(ex)) {
                return null;
            }
            throw ex instanceof CompletionException ce ? ce : new CompletionException(ex);
        });
    }
}
