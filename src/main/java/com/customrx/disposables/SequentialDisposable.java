package com.customrx.disposables;

import com.customrx.Disposable;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public final class SequentialDisposable implements Disposable {
    private final AtomicReference<Disposable> current = new AtomicReference<>();
    private final AtomicBoolean disposed = new AtomicBoolean(false);

    public void replace(Disposable next) {
        if (next == null) {
            return;
        }

        if (disposed.get()) {
            next.dispose();
            return;
        }

        Disposable previous = current.getAndSet(next);
        if (previous != null) {
            previous.dispose();
        }

        if (disposed.get()) {
            Disposable actual = current.getAndSet(null);
            if (actual != null) {
                actual.dispose();
            }
        }
    }

    @Override
    public void dispose() {
        if (!disposed.compareAndSet(false, true)) {
            return;
        }

        Disposable actual = current.getAndSet(null);
        if (actual != null) {
            actual.dispose();
        }
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }
}
