package com.customrx;

public interface Scheduler extends AutoCloseable {
    Disposable execute(Runnable task);

    void shutdown();

    @Override
    default void close() {
        shutdown();
    }
}
