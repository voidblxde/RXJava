package rxjava.demo;

import rxjava.Observable;
import rxjava.Observer;
import rxjava.Schedulers;

public final class Demo {

    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== map + filter ===");
        Observable.just(1, 2, 3, 4, 5, 6)
                .filter(value -> value % 2 == 0)
                .map(value -> value * 10)
                .subscribe(new ConsoleObserver<>("Result"));

        System.out.println("\n=== flatMap ===");
        Observable.just("a", "b")
                .flatMap(letter -> Observable.just(
                        letter + "1",
                        letter + "2"
                ))
                .subscribe(new ConsoleObserver<>("Flat"));

        System.out.println("\n=== subscribeOn + observeOn ===");
        Observable.<String>create(observer -> {
                    System.out.println("Subscribe thread: " + Thread.currentThread().getName());
                    observer.onNext("hello");
                    observer.onComplete();
                })
                .subscribeOn(Schedulers.io())
                .observeOn(Schedulers.single())
                .subscribe(new Observer<String>() {
                    @Override
                    public void onNext(String item) {
                        System.out.println("Observe thread: " + Thread.currentThread().getName());
                        System.out.println("Scheduler onNext: " + item);
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("Scheduler onError: " + t.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("Scheduler onComplete");
                    }
                });

        Thread.sleep(500);
    }

    private static class ConsoleObserver<T> implements Observer<T> {

        private final String prefix;

        ConsoleObserver(String prefix) {
            this.prefix = prefix;
        }

        @Override
        public void onNext(T item) {
            System.out.println(prefix + " onNext: " + item);
        }

        @Override
        public void onError(Throwable t) {
            System.out.println(prefix + " onError: " + t.getMessage());
        }

        @Override
        public void onComplete() {
            System.out.println(prefix + " onComplete");
        }
    }
}
