package com.customrx.disposables;

import com.customrx.Disposable;

import java.util.Objects;
import java.util.concurrent.Future;

public final class FutureDisposable implements Disposable {
    private final Future<?> future;

    public FutureDisposable(Future<?> future) {
        this.future = Objects.requireNonNull(future, "future");
    }

    @Override
    public void dispose() {
        future.cancel(false);
    }

    @Override
    public boolean isDisposed() {
        return future.isCancelled() || future.isDone();
    }
}
