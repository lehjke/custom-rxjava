package com.customrx;

import com.customrx.schedulers.Schedulers;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

class ObservableSchedulersTest {

    @Test
    void subscribeOnMovesSubscriptionWorkToSchedulerThread() {
        String testThread = Thread.currentThread().getName();
        AtomicReference<String> sourceThread = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        try (Scheduler scheduler = Schedulers.single()) {
            Observable.<Integer>create(emitter -> {
                        sourceThread.set(Thread.currentThread().getName());
                        emitter.onNext(1);
                        emitter.onComplete();
                    })
                    .subscribeOn(scheduler)
                    .subscribe(new Observer<>() {
                        @Override
                        public void onNext(Integer item) {
                        }

                        @Override
                        public void onError(Throwable t) {
                            fail(t);
                        }

                        @Override
                        public void onComplete() {
                            latch.countDown();
                        }
                    });

            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail(e);
        }

        assertNotEquals(testThread, sourceThread.get());
        assertTrue(sourceThread.get().startsWith("custom-rx-single"));
    }

    @Test
    void observeOnMovesDownstreamCallbacksToSchedulerThread() {
        String testThread = Thread.currentThread().getName();
        AtomicReference<String> nextThread = new AtomicReference<>();
        CountDownLatch latch = new CountDownLatch(1);

        try (Scheduler scheduler = Schedulers.single()) {
            Disposable disposable = Observable.<Integer>create(emitter -> emitter.onNext(1))
                    .observeOn(scheduler)
                    .subscribe(new Observer<>() {
                        @Override
                        public void onNext(Integer item) {
                            nextThread.compareAndSet(null, Thread.currentThread().getName());
                            latch.countDown();
                        }

                        @Override
                        public void onError(Throwable t) {
                            fail(t);
                        }

                        @Override
                        public void onComplete() {
                        }
                    });

            assertTrue(latch.await(5, TimeUnit.SECONDS));
            disposable.dispose();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail(e);
        }

        assertNotEquals(testThread, nextThread.get());
        assertTrue(nextThread.get().startsWith("custom-rx-single"));
    }

    @Test
    void computationSchedulerExecutesMultipleTasks() {
        CountDownLatch latch = new CountDownLatch(2);
        AtomicReference<String> firstThread = new AtomicReference<>();
        AtomicReference<String> secondThread = new AtomicReference<>();

        try (Scheduler scheduler = Schedulers.computation()) {
            scheduler.execute(() -> {
                firstThread.set(Thread.currentThread().getName());
                latch.countDown();
            });
            scheduler.execute(() -> {
                secondThread.set(Thread.currentThread().getName());
                latch.countDown();
            });

            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail(e);
        }

        assertTrue(firstThread.get().startsWith("custom-rx-computation"));
        assertTrue(secondThread.get().startsWith("custom-rx-computation"));
    }

    @Test
    void ioSchedulerExecutesTaskOnIoThread() {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        try (Scheduler scheduler = Schedulers.io()) {
            scheduler.execute(() -> {
                threadName.set(Thread.currentThread().getName());
                latch.countDown();
            });

            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail(e);
        }

        assertTrue(threadName.get().startsWith("custom-rx-io"));
    }

    @Test
    void singleThreadSchedulerReusesOneThreadForMultipleTasks() {
        CountDownLatch latch = new CountDownLatch(2);
        AtomicReference<String> firstThread = new AtomicReference<>();
        AtomicReference<String> secondThread = new AtomicReference<>();

        try (Scheduler scheduler = Schedulers.single()) {
            scheduler.execute(() -> {
                firstThread.set(Thread.currentThread().getName());
                latch.countDown();
            });
            scheduler.execute(() -> {
                secondThread.set(Thread.currentThread().getName());
                latch.countDown();
            });

            assertTrue(latch.await(5, TimeUnit.SECONDS));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            fail(e);
        }

        assertEquals(firstThread.get(), secondThread.get());
        assertTrue(firstThread.get().startsWith("custom-rx-single"));
    }
}
