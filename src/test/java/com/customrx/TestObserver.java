package com.customrx;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;

final class TestObserver<T> implements Observer<T> {
    private final List<T> values = new CopyOnWriteArrayList<>();
    private final AtomicReference<Throwable> error = new AtomicReference<>();
    private volatile boolean completed;
    private volatile String threadName;

    @Override
    public void onNext(T item) {
        threadName = Thread.currentThread().getName();
        values.add(item);
    }

    @Override
    public void onError(Throwable t) {
        threadName = Thread.currentThread().getName();
        error.set(t);
    }

    @Override
    public void onComplete() {
        threadName = Thread.currentThread().getName();
        completed = true;
    }

    List<T> values() {
        return values;
    }

    Throwable error() {
        return error.get();
    }

    boolean completed() {
        return completed;
    }

    String threadName() {
        return threadName;
    }
}
