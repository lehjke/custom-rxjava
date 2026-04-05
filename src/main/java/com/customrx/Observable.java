package com.customrx;

import com.customrx.disposables.CompositeDisposable;
import com.customrx.disposables.SequentialDisposable;

import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Predicate;

public final class Observable<T> {
    private final ObservableOnSubscribe<T> source;

    private Observable(ObservableOnSubscribe<T> source) {
        this.source = Objects.requireNonNull(source, "source");
    }

    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<>(source);
    }

    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        Objects.requireNonNull(items, "items");
        return create(emitter -> {
            for (T item : items) {
                if (emitter.isDisposed()) {
                    return;
                }
                emitter.onNext(item);
            }
            emitter.onComplete();
        });
    }

    public static <T> Observable<T> fromIterable(Iterable<T> iterable) {
        Objects.requireNonNull(iterable, "iterable");
        return create(emitter -> {
            for (T item : iterable) {
                if (emitter.isDisposed()) {
                    return;
                }
                emitter.onNext(item);
            }
            emitter.onComplete();
        });
    }

    public static <T> Observable<T> error(Throwable throwable) {
        Objects.requireNonNull(throwable, "throwable");
        return create(emitter -> emitter.onError(throwable));
    }

    public Disposable subscribe(Observer<? super T> observer) {
        Objects.requireNonNull(observer, "observer");
        return subscribeActual(observer, new CompositeDisposable());
    }

    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        Objects.requireNonNull(mapper, "mapper");

        return create(emitter -> {
            CompositeDisposable upstreamResources = new CompositeDisposable();
            emitter.addDisposable(upstreamResources);

            Observable.this.subscribeActual(new Observer<>() {
                @Override
                public void onNext(T item) {
                    if (emitter.isDisposed()) {
                        return;
                    }

                    R mappedItem;
                    try {
                        mappedItem = mapper.apply(item);
                    } catch (Throwable throwable) {
                        upstreamResources.dispose();
                        emitter.onError(throwable);
                        return;
                    }

                    emitter.onNext(mappedItem);
                }

                @Override
                public void onError(Throwable t) {
                    emitter.onError(t);
                }

                @Override
                public void onComplete() {
                    emitter.onComplete();
                }
            }, upstreamResources);
        });
    }

    public Observable<T> filter(Predicate<? super T> predicate) {
        Objects.requireNonNull(predicate, "predicate");

        return create(emitter -> {
            CompositeDisposable upstreamResources = new CompositeDisposable();
            emitter.addDisposable(upstreamResources);

            Observable.this.subscribeActual(new Observer<>() {
                @Override
                public void onNext(T item) {
                    if (emitter.isDisposed()) {
                        return;
                    }

                    boolean shouldEmit;
                    try {
                        shouldEmit = predicate.test(item);
                    } catch (Throwable throwable) {
                        upstreamResources.dispose();
                        emitter.onError(throwable);
                        return;
                    }

                    if (shouldEmit) {
                        emitter.onNext(item);
                    }
                }

                @Override
                public void onError(Throwable t) {
                    emitter.onError(t);
                }

                @Override
                public void onComplete() {
                    emitter.onComplete();
                }
            }, upstreamResources);
        });
    }

    public <R> Observable<R> flatMap(Function<? super T, Observable<R>> mapper) {
        Objects.requireNonNull(mapper, "mapper");

        return create(emitter -> {
            CompositeDisposable operatorResources = new CompositeDisposable();
            CompositeDisposable upstreamResources = new CompositeDisposable();
            CompositeDisposable innerSubscriptions = new CompositeDisposable();

            operatorResources.add(upstreamResources);
            operatorResources.add(innerSubscriptions);
            emitter.addDisposable(operatorResources);

            AtomicInteger activeSubscriptions = new AtomicInteger(1);
            AtomicBoolean terminated = new AtomicBoolean(false);

            Observer<T> outerObserver = new Observer<>() {
                @Override
                public void onNext(T item) {
                    if (emitter.isDisposed() || terminated.get()) {
                        return;
                    }

                    Observable<R> innerObservable;
                    try {
                        innerObservable = Objects.requireNonNull(mapper.apply(item), "mapper returned null");
                    } catch (Throwable throwable) {
                        fail(throwable);
                        return;
                    }

                    activeSubscriptions.incrementAndGet();
                    CompositeDisposable innerResources = new CompositeDisposable();
                    innerSubscriptions.add(innerResources);

                    innerObservable.subscribeActual(new Observer<>() {
                        @Override
                        public void onNext(R innerItem) {
                            if (!emitter.isDisposed() && !terminated.get()) {
                                emitter.onNext(innerItem);
                            }
                        }

                        @Override
                        public void onError(Throwable t) {
                            fail(t);
                        }

                        @Override
                        public void onComplete() {
                            completeOne();
                        }
                    }, innerResources);
                }

                @Override
                public void onError(Throwable t) {
                    fail(t);
                }

                @Override
                public void onComplete() {
                    completeOne();
                }

                private void completeOne() {
                    if (activeSubscriptions.decrementAndGet() == 0 && terminated.compareAndSet(false, true)) {
                        emitter.onComplete();
                    }
                }

                private void fail(Throwable throwable) {
                    if (terminated.compareAndSet(false, true)) {
                        operatorResources.dispose();
                        emitter.onError(throwable);
                    }
                }
            };

            Observable.this.subscribeActual(outerObserver, upstreamResources);
        });
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        Objects.requireNonNull(scheduler, "scheduler");

        return create(emitter -> {
            CompositeDisposable operatorResources = new CompositeDisposable();
            CompositeDisposable upstreamResources = new CompositeDisposable();

            operatorResources.add(upstreamResources);
            emitter.addDisposable(operatorResources);

            operatorResources.add(scheduler.execute(() -> {
                if (emitter.isDisposed()) {
                    return;
                }

                Observable.this.subscribeActual(new Observer<>() {
                    @Override
                    public void onNext(T item) {
                        emitter.onNext(item);
                    }

                    @Override
                    public void onError(Throwable t) {
                        emitter.onError(t);
                    }

                    @Override
                    public void onComplete() {
                        emitter.onComplete();
                    }
                }, upstreamResources);
            }));
        });
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        Objects.requireNonNull(scheduler, "scheduler");

        return create(emitter -> {
            CompositeDisposable operatorResources = new CompositeDisposable();
            CompositeDisposable upstreamResources = new CompositeDisposable();

            Queue<Signal<T>> queue = new ConcurrentLinkedQueue<>();
            AtomicInteger workInProgress = new AtomicInteger();
            AtomicBoolean terminated = new AtomicBoolean(false);
            SequentialDisposable scheduledDrain = new SequentialDisposable();

            operatorResources.add(upstreamResources);
            operatorResources.add(scheduledDrain);
            emitter.addDisposable(operatorResources);

            Runnable drain = () -> {
                int missed = 1;
                while (!emitter.isDisposed()) {
                    Signal<T> signal;
                    while ((signal = queue.poll()) != null) {
                        if (signal.error != null) {
                            emitter.onError(signal.error);
                            return;
                        }

                        if (signal.complete) {
                            emitter.onComplete();
                            return;
                        }

                        emitter.onNext(signal.item);
                        if (emitter.isDisposed()) {
                            return;
                        }
                    }

                    missed = workInProgress.addAndGet(-missed);
                    if (missed == 0) {
                        return;
                    }
                }
            };

            Observer<T> observer = new Observer<>() {
                @Override
                public void onNext(T item) {
                    if (terminated.get()) {
                        return;
                    }
                    queue.offer(Signal.next(item));
                    scheduleDrain();
                }

                @Override
                public void onError(Throwable t) {
                    if (terminated.compareAndSet(false, true)) {
                        queue.offer(Signal.error(t));
                        scheduleDrain();
                    }
                }

                @Override
                public void onComplete() {
                    if (terminated.compareAndSet(false, true)) {
                        queue.offer(Signal.complete());
                        scheduleDrain();
                    }
                }

                private void scheduleDrain() {
                    if (workInProgress.getAndIncrement() == 0) {
                        scheduledDrain.replace(scheduler.execute(drain));
                    }
                }
            };

            Observable.this.subscribeActual(observer, upstreamResources);
        });
    }

    private Disposable subscribeActual(Observer<? super T> observer, CompositeDisposable sharedResources) {
        CreateEmitter<T> emitter = new CreateEmitter<>(observer, sharedResources);
        try {
            source.subscribe(emitter);
        } catch (Throwable throwable) {
            emitter.onError(throwable);
        }
        return emitter;
    }

    private static final class CreateEmitter<T> implements ObservableEmitter<T>, Disposable {
        private final Observer<? super T> observer;
        private final CompositeDisposable resources;
        private final Object signalLock = new Object();
        private volatile boolean terminated;
        private volatile boolean disposed;

        private CreateEmitter(Observer<? super T> observer, CompositeDisposable resources) {
            this.observer = observer;
            this.resources = resources;
        }

        @Override
        public void onNext(T item) {
            if (item == null) {
                onError(new NullPointerException("item == null"));
                return;
            }

            Throwable observerFailure = null;

            synchronized (signalLock) {
                if (terminated || isDisposed()) {
                    return;
                }

                try {
                    observer.onNext(item);
                    return;
                } catch (Throwable throwable) {
                    terminated = true;
                    observerFailure = throwable;
                }
            }

            resources.dispose();
            safeOnError(observerFailure);
        }

        @Override
        public void onError(Throwable t) {
            Throwable error = t == null ? new NullPointerException("throwable == null") : t;
            boolean shouldNotify = false;

            synchronized (signalLock) {
                if (!terminated && !isDisposed()) {
                    terminated = true;
                    shouldNotify = true;
                }
            }

            if (!shouldNotify) {
                return;
            }

            resources.dispose();
            safeOnError(error);
        }

        @Override
        public void onComplete() {
            boolean shouldNotify = false;

            synchronized (signalLock) {
                if (!terminated && !isDisposed()) {
                    terminated = true;
                    shouldNotify = true;
                }
            }

            if (!shouldNotify) {
                return;
            }

            resources.dispose();
            try {
                observer.onComplete();
            } catch (Throwable ignored) {
            }
        }

        @Override
        public boolean isDisposed() {
            return disposed || resources.isDisposed();
        }

        @Override
        public void addDisposable(Disposable disposable) {
            resources.add(disposable);
        }

        @Override
        public void dispose() {
            disposed = true;
            resources.dispose();
        }

        private void safeOnError(Throwable throwable) {
            try {
                observer.onError(throwable);
            } catch (Throwable ignored) {
            }
        }
    }

    private static final class Signal<T> {
        private final T item;
        private final Throwable error;
        private final boolean complete;

        private Signal(T item, Throwable error, boolean complete) {
            this.item = item;
            this.error = error;
            this.complete = complete;
        }

        private static <T> Signal<T> next(T item) {
            return new Signal<>(item, null, false);
        }

        private static <T> Signal<T> error(Throwable error) {
            return new Signal<>(null, error, false);
        }

        private static <T> Signal<T> complete() {
            return new Signal<>(null, null, true);
        }
    }
}
