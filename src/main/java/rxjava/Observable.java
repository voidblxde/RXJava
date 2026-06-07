package rxjava;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class Observable<T> {

    private final ObservableOnSubscribe<T> source;
    private final Scheduler subscribeScheduler;
    private final Scheduler observeScheduler;

    private Observable(ObservableOnSubscribe<T> source,
                       Scheduler subscribeScheduler,
                       Scheduler observeScheduler) {
        this.source = source;
        this.subscribeScheduler = subscribeScheduler;
        this.observeScheduler = observeScheduler;
    }

    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<>(source, null, null);
    }

    @SafeVarargs
    public static <T> Observable<T> just(T... items) {
        return create(observer -> {
            for (T item : items) {
                observer.onNext(item);
            }
            observer.onComplete();
        });
    }

    public Disposable subscribe(Observer<T> observer) {
        SubscriptionDisposable disposable = new SubscriptionDisposable();
        SafeObserver<T> safeObserver = new SafeObserver<>(observer, disposable, observeScheduler);

        Runnable subscribeAction = () -> {
            if (disposable.isDisposed()) {
                return;
            }
            try {
                source.subscribe(safeObserver);
            } catch (Throwable error) {
                safeObserver.onError(error);
            }
        };

        if (subscribeScheduler != null) {
            subscribeScheduler.execute(subscribeAction);
        } else {
            subscribeAction.run();
        }

        return disposable;
    }

    public <R> Observable<R> map(Function<T, R> mapper) {
        return new Observable<>(out -> subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                try {
                    out.onNext(mapper.apply(item));
                } catch (Throwable error) {
                    out.onError(error);
                }
            }

            @Override
            public void onError(Throwable t) {
                out.onError(t);
            }

            @Override
            public void onComplete() {
                out.onComplete();
            }
        }), subscribeScheduler, observeScheduler);
    }

    public Observable<T> filter(Predicate<T> predicate) {
        return new Observable<>(out -> subscribe(new Observer<T>() {
            @Override
            public void onNext(T item) {
                try {
                    if (predicate.test(item)) {
                        out.onNext(item);
                    }
                } catch (Throwable error) {
                    out.onError(error);
                }
            }

            @Override
            public void onError(Throwable t) {
                out.onError(t);
            }

            @Override
            public void onComplete() {
                out.onComplete();
            }
        }), subscribeScheduler, observeScheduler);
    }

    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        return new Observable<>(out -> {
            AtomicInteger activeSources = new AtomicInteger(1);
            AtomicBoolean terminated = new AtomicBoolean(false);
            CompositeDisposable composite = new CompositeDisposable();

            Disposable parentDisposable = subscribe(new Observer<T>() {
                @Override
                public void onNext(T item) {
                    if (terminated.get() || composite.isDisposed()) {
                        return;
                    }
                    try {
                        Observable<R> inner = mapper.apply(item);
                        activeSources.incrementAndGet();
                        Disposable child = inner.subscribe(new Observer<R>() {
                            @Override
                            public void onNext(R value) {
                                if (!composite.isDisposed()) {
                                    out.onNext(value);
                                }
                            }

                            @Override
                            public void onError(Throwable t) {
                                if (terminated.compareAndSet(false, true)) {
                                    composite.dispose();
                                    out.onError(t);
                                }
                            }

                            @Override
                            public void onComplete() {
                                completeInner();
                            }
                        });
                        composite.add(child);
                    } catch (Throwable error) {
                        if (terminated.compareAndSet(false, true)) {
                            composite.dispose();
                            out.onError(error);
                        }
                    }
                }

                @Override
                public void onError(Throwable t) {
                    if (terminated.compareAndSet(false, true)) {
                        composite.dispose();
                        out.onError(t);
                    }
                }

                @Override
                public void onComplete() {
                    completeInner();
                }

                private void completeInner() {
                    if (activeSources.decrementAndGet() == 0 && !terminated.get() && !composite.isDisposed()) {
                        out.onComplete();
                    }
                }
            });
            composite.add(parentDisposable);
        }, subscribeScheduler, observeScheduler);
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        return new Observable<>(source, scheduler, observeScheduler);
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        return new Observable<>(source, subscribeScheduler, scheduler);
    }
}
