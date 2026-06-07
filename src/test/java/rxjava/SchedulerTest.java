package rxjava;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class SchedulerTest {

    @Test
    void ioSchedulerExecutesTaskAsynchronously() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        Schedulers.io().execute(() -> {
            threadName.set(Thread.currentThread().getName());
            latch.countDown();
        });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertTrue(threadName.get().startsWith("rxjava-io-"));
    }

    @Test
    void computationSchedulerExecutesTask() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        Schedulers.computation().execute(() -> {
            threadName.set(Thread.currentThread().getName());
            latch.countDown();
        });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertTrue(threadName.get().startsWith("rxjava-computation-"));
    }

    @Test
    void singleSchedulerUsesSameThread() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(2);
        List<String> threadNames = Collections.synchronizedList(new ArrayList<>());

        Scheduler scheduler = Schedulers.single();
        scheduler.execute(() -> {
            threadNames.add(Thread.currentThread().getName());
            latch.countDown();
        });
        scheduler.execute(() -> {
            threadNames.add(Thread.currentThread().getName());
            latch.countDown();
        });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertEquals(2, threadNames.size());
        assertEquals(threadNames.get(0), threadNames.get(1));
        assertEquals("rxjava-single", threadNames.get(0));
    }

    @Test
    void subscribeOnRunsSubscriptionOnScheduler() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> subscribeThread = new AtomicReference<>();

        Observable.<String>create(observer -> {
                    subscribeThread.set(Thread.currentThread().getName());
                    observer.onNext("ok");
                    observer.onComplete();
                })
                .subscribeOn(Schedulers.io())
                .subscribe(new Observer<String>() {
                    @Override
                    public void onNext(String item) {
                    }

                    @Override
                    public void onError(Throwable t) {
                    }

                    @Override
                    public void onComplete() {
                        latch.countDown();
                    }
                });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertTrue(subscribeThread.get().startsWith("rxjava-io-"));
    }

    @Test
    void observeOnDeliversEventsOnScheduler() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> observeThread = new AtomicReference<>();

        Observable.just("data")
                .observeOn(Schedulers.single())
                .subscribe(new Observer<String>() {
                    @Override
                    public void onNext(String item) {
                        observeThread.set(Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                    }

                    @Override
                    public void onComplete() {
                        latch.countDown();
                    }
                });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertEquals("rxjava-single", observeThread.get());
    }

    @Test
    void subscribeOnAndObserveOnCanUseDifferentSchedulers() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> subscribeThread = new AtomicReference<>();
        AtomicReference<String> observeThread = new AtomicReference<>();

        Observable.<String>create(observer -> {
                    subscribeThread.set(Thread.currentThread().getName());
                    observer.onNext("data");
                    observer.onComplete();
                })
                .subscribeOn(Schedulers.computation())
                .observeOn(Schedulers.single())
                .subscribe(new Observer<String>() {
                    @Override
                    public void onNext(String item) {
                        observeThread.set(Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                    }

                    @Override
                    public void onComplete() {
                        latch.countDown();
                    }
                });

        assertTrue(latch.await(2, TimeUnit.SECONDS));
        assertTrue(subscribeThread.get().startsWith("rxjava-computation-"));
        assertEquals("rxjava-single", observeThread.get());
        assertNotEquals(subscribeThread.get(), observeThread.get());
    }
}
