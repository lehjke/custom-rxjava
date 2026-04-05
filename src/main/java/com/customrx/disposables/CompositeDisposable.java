package com.customrx.disposables;

import com.customrx.Disposable;

import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

public final class CompositeDisposable implements Disposable {
    private final CopyOnWriteArrayList<Disposable> disposables = new CopyOnWriteArrayList<>();
    private final AtomicBoolean disposed = new AtomicBoolean(false);

    public void add(Disposable disposable) {
        Objects.requireNonNull(disposable, "disposable");

        if (disposed.get()) {
            disposable.dispose();
            return;
        }

        disposables.add(disposable);
        if (disposed.get() && disposables.remove(disposable)) {
            disposable.dispose();
        }
    }

    @Override
    public void dispose() {
        if (!disposed.compareAndSet(false, true)) {
            return;
        }

        for (Disposable disposable : disposables) {
            disposable.dispose();
        }
        disposables.clear();
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }
}
