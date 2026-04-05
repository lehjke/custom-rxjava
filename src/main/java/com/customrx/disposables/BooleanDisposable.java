package com.customrx.disposables;

import com.customrx.Disposable;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

public final class BooleanDisposable implements Disposable {
    private final AtomicBoolean disposed = new AtomicBoolean(false);
    private final Runnable onDispose;

    public BooleanDisposable() {
        this(() -> {
        });
    }

    public BooleanDisposable(Runnable onDispose) {
        this.onDispose = Objects.requireNonNull(onDispose, "onDispose");
    }

    @Override
    public void dispose() {
        if (disposed.compareAndSet(false, true)) {
            onDispose.run();
        }
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }
}
