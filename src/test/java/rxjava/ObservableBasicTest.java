package rxjava;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ObservableBasicTest {

    @Test
    void createEmitsItemsAndCompletes() {
        List<Integer> values = new ArrayList<>();

        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onNext(2);
            observer.onComplete();
        }).subscribe(new TestObserver<>(values));

        assertEquals(List.of(1, 2), values);
    }

    @Test
    void justEmitsAllItems() {
        List<String> values = new ArrayList<>();

        Observable.just("a", "b", "c").subscribe(new TestObserver<>(values));

        assertEquals(List.of("a", "b", "c"), values);
    }

    @Test
    void subscribeHandlesSourceError() {
        AtomicReference<Throwable> error = new AtomicReference<>();
        RuntimeException expected = new RuntimeException("source failed");

        Observable.create(observer -> {
            throw expected;
        }).subscribe(new Observer<Object>() {
            @Override
            public void onNext(Object item) {
            }

            @Override
            public void onError(Throwable t) {
                error.set(t);
            }

            @Override
            public void onComplete() {
            }
        });

        assertSame(expected, error.get());
    }

    @Test
    void subscribeHandlesObserverErrorDuringEmission() {
        AtomicReference<Throwable> error = new AtomicReference<>();

        Observable.<Integer>create(observer -> {
            observer.onNext(1);
            observer.onError(new IllegalStateException("emission failed"));
        }).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
            }

            @Override
            public void onError(Throwable t) {
                error.set(t);
            }

            @Override
            public void onComplete() {
            }
        });

        assertEquals("emission failed", error.get().getMessage());
    }

    @Test
    void disposeStopsFurtherEvents() throws InterruptedException {
        List<Integer> values = new ArrayList<>();
        CountDownLatch firstItemReceived = new CountDownLatch(1);
        CountDownLatch startEmission = new CountDownLatch(1);

        Disposable disposable = Observable.<Integer>create(observer -> {
            Schedulers.single().execute(() -> {
                try {
                    startEmission.await(2, TimeUnit.SECONDS);
                    observer.onNext(1);
                    Thread.sleep(100);
                    observer.onNext(2);
                    observer.onComplete();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            });
        }).subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                values.add(item);
                if (item == 1) {
                    firstItemReceived.countDown();
                }
            }

            @Override
            public void onError(Throwable t) {
            }

            @Override
            public void onComplete() {
                values.add(-1);
            }
        });

        startEmission.countDown();
        assertTrue(firstItemReceived.await(2, TimeUnit.SECONDS));
        disposable.dispose();

        Thread.sleep(200);
        assertEquals(List.of(1), values);
        assertTrue(disposable.isDisposed());
    }

    @Test
    void onCompleteCalledOnlyOnceAfterError() {
        AtomicBoolean completed = new AtomicBoolean(false);
        AtomicReference<Throwable> error = new AtomicReference<>();

        Observable.create(observer -> {
            observer.onError(new RuntimeException("boom"));
            observer.onComplete();
        }).subscribe(new Observer<Object>() {
            @Override
            public void onNext(Object item) {
            }

            @Override
            public void onError(Throwable t) {
                error.set(t);
            }

            @Override
            public void onComplete() {
                completed.set(true);
            }
        });

        assertNotNull(error.get());
        assertFalse(completed.get());
    }

    private static final class TestObserver<T> implements Observer<T> {

        private final List<T> values;

        private TestObserver(List<T> values) {
            this.values = values;
        }

        @Override
        public void onNext(T item) {
            values.add(item);
        }

        @Override
        public void onError(Throwable t) {
            throw new AssertionError(t);
        }

        @Override
        public void onComplete() {
        }
    }
}
