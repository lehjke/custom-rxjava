package com.customrx;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ObservableOperatorsTest {

    @Test
    void subscribeReceivesAllValuesAndCompletes() {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.just(1, 2, 3).subscribe(observer);

        assertEquals(List.of(1, 2, 3), observer.values());
        assertTrue(observer.completed());
        assertNull(observer.error());
    }

    @Test
    void mapTransformsEachItem() {
        TestObserver<String> observer = new TestObserver<>();

        Observable.just(1, 2, 3)
                .map(value -> "v" + (value * 2))
                .subscribe(observer);

        assertEquals(List.of("v2", "v4", "v6"), observer.values());
        assertTrue(observer.completed());
    }

    @Test
    void filterKeepsOnlyMatchingValues() {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.just(1, 2, 3, 4, 5)
                .filter(value -> value % 2 == 0)
                .subscribe(observer);

        assertEquals(List.of(2, 4), observer.values());
        assertTrue(observer.completed());
    }

    @Test
    void flatMapFlattensInnerObservables() {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.<Integer>just(1, 2)
                .flatMap(value -> Observable.<Integer>just(value, value * 10))
                .subscribe(observer);

        assertEquals(List.of(1, 10, 2, 20), observer.values());
        assertTrue(observer.completed());
    }

    @Test
    void mapPropagatesMapperExceptionToOnError() {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.<Integer>just(1)
                .<Integer>map(value -> {
                    throw new IllegalStateException("boom");
                })
                .subscribe(observer);

        assertTrue(observer.error() instanceof IllegalStateException);
        assertEquals("boom", observer.error().getMessage());
    }

    @Test
    void flatMapPropagatesMapperExceptionToOnError() {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.<Integer>just(1, 2)
                .<Integer>flatMap(value -> {
                    if (value == 2) {
                        throw new IllegalArgumentException("bad item");
                    }
                    return Observable.<Integer>just(value);
                })
                .subscribe(observer);

        assertTrue(observer.error() instanceof IllegalArgumentException);
        assertEquals("bad item", observer.error().getMessage());
    }

    @Test
    void filterPropagatesPredicateExceptionToOnError() {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.just(1, 2, 3)
                .filter(value -> {
                    if (value == 2) {
                        throw new IllegalStateException("predicate failure");
                    }
                    return true;
                })
                .subscribe(observer);

        assertEquals(List.of(1), observer.values());
        assertTrue(observer.error() instanceof IllegalStateException);
        assertEquals("predicate failure", observer.error().getMessage());
        assertFalse(observer.completed());
    }

    @Test
    void flatMapPropagatesInnerObservableError() {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.just(1, 2)
                .flatMap(value -> value == 2
                        ? Observable.error(new RuntimeException("inner failure"))
                        : Observable.just(value))
                .subscribe(observer);

        assertEquals(List.of(1), observer.values());
        assertTrue(observer.error() instanceof RuntimeException);
        assertEquals("inner failure", observer.error().getMessage());
        assertFalse(observer.completed());
    }

    @Test
    void sourceErrorReachesObserver() {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.<Integer>error(new RuntimeException("source failure"))
                .subscribe(observer);

        assertTrue(observer.error() instanceof RuntimeException);
        assertEquals("source failure", observer.error().getMessage());
    }

    @Test
    void subscribeReturnsDisposableThatCanStopFurtherSignals() throws InterruptedException {
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch finished = new CountDownLatch(1);
        TestObserver<Integer> observer = new TestObserver<>();

        Disposable disposable = Observable.<Integer>create(emitter -> {
            Thread worker = new Thread(() -> {
                started.countDown();
                try {
                    release.await(5, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    emitter.onError(e);
                    return;
                }

                emitter.onNext(1);
                emitter.onNext(2);
                emitter.onComplete();
                finished.countDown();
            }, "custom-rx-test-worker");
            worker.setDaemon(true);
            worker.start();
        }).subscribe(observer);

        assertTrue(started.await(5, TimeUnit.SECONDS));
        disposable.dispose();
        release.countDown();
        assertTrue(finished.await(5, TimeUnit.SECONDS));

        assertEquals(List.of(), observer.values());
        assertNull(observer.error());
        assertFalse(observer.completed());
    }
}
