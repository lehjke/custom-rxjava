package com.customrx.schedulers;

import com.customrx.Disposable;
import com.customrx.Scheduler;
import com.customrx.disposables.FutureDisposable;

import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;

abstract class AbstractExecutorScheduler implements Scheduler {
    private final ExecutorService executorService;

    protected AbstractExecutorScheduler(ExecutorService executorService) {
        this.executorService = Objects.requireNonNull(executorService, "executorService");
    }

    @Override
    public Disposable execute(Runnable task) {
        Future<?> future = executorService.submit(task);
        return new FutureDisposable(future);
    }

    @Override
    public void shutdown() {
        executorService.shutdownNow();
    }
}
