package com.customrx.schedulers;

import com.customrx.Scheduler;

public final class Schedulers {
    private Schedulers() {
    }

    public static Scheduler io() {
        return new IOThreadScheduler();
    }

    public static Scheduler computation() {
        return new ComputationScheduler();
    }

    public static Scheduler single() {
        return new SingleThreadScheduler();
    }
}
