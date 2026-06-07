package rxjava;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class OperatorsTest {

    @Test
    void mapTransformsValues() {
        List<Integer> values = new ArrayList<>();

        Observable.just(1, 2, 3)
                .map(value -> value * 2)
                .subscribe(collectingObserver(values));

        assertEquals(List.of(2, 4, 6), values);
    }

    @Test
    void mapPropagatesMapperError() {
        AtomicReference<Throwable> error = new AtomicReference<>();

        Observable.just(1, 2)
                .map((Function<Integer, Integer>) value -> {
                    throw new IllegalArgumentException("map failed");
                })
                .subscribe(new Observer<Integer>() {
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

        assertEquals("map failed", error.get().getMessage());
    }

    @Test
    void filterKeepsMatchingElements() {
        List<Integer> values = new ArrayList<>();

        Observable.just(1, 2, 3, 4, 5)
                .filter(value -> value % 2 == 0)
                .subscribe(collectingObserver(values));

        assertEquals(List.of(2, 4), values);
    }

    @Test
    void filterPropagatesPredicateError() {
        AtomicReference<Throwable> error = new AtomicReference<>();

        Observable.just(1)
                .filter(value -> {
                    throw new IllegalStateException("filter failed");
                })
                .subscribe(new Observer<Integer>() {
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

        assertEquals("filter failed", error.get().getMessage());
    }

    @Test
    void flatMapMergesInnerStreams() {
        List<String> values = new ArrayList<>();

        Observable.just(1, 2)
                .flatMap(value -> Observable.just("v" + value + "-a", "v" + value + "-b"))
                .subscribe(collectingObserver(values));

        assertEquals(List.of("v1-a", "v1-b", "v2-a", "v2-b"), values);
    }

    @Test
    void flatMapPropagatesInnerError() {
        AtomicReference<Throwable> error = new AtomicReference<>();

        Observable.just(1)
                .flatMap(value -> Observable.create(observer ->
                        observer.onError(new RuntimeException("inner failed"))))
                .subscribe(new Observer<Object>() {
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

        assertEquals("inner failed", error.get().getMessage());
    }

    @Test
    void chainedOperatorsWorkTogether() {
        List<String> values = new ArrayList<>();

        Observable.just(1, 2, 3, 4, 5, 6)
                .filter(value -> value > 2)
                .map(value -> "n" + value)
                .subscribe(collectingObserver(values));

        assertEquals(List.of("n3", "n4", "n5", "n6"), values);
    }

    private static <T> Observer<T> collectingObserver(List<T> target) {
        return new Observer<T>() {
            @Override
            public void onNext(T item) {
                target.add(item);
            }

            @Override
            public void onError(Throwable t) {
                throw new AssertionError(t);
            }

            @Override
            public void onComplete() {
            }
        };
    }
}
