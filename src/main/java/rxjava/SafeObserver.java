package rxjava;

final class SafeObserver<T> implements Observer<T> {

    private final Observer<T> actual;
    private final Disposable disposable;
    private final Scheduler observeScheduler;
    private final Object lock = new Object();
    private boolean terminated;

    SafeObserver(Observer<T> actual, Disposable disposable, Scheduler observeScheduler) {
        this.actual = actual;
        this.disposable = disposable;
        this.observeScheduler = observeScheduler;
    }

    @Override
    public void onNext(T item) {
        deliver(() -> actual.onNext(item));
    }

    @Override
    public void onError(Throwable t) {
        deliver(() -> {
            synchronized (lock) {
                if (terminated) {
                    return;
                }
                terminated = true;
            }
            actual.onError(t);
        });
    }

    @Override
    public void onComplete() {
        deliver(() -> {
            synchronized (lock) {
                if (terminated) {
                    return;
                }
                terminated = true;
            }
            actual.onComplete();
        });
    }

    private void deliver(Runnable action) {
        if (disposable.isDisposed()) {
            return;
        }
        Runnable guarded = () -> {
            if (disposable.isDisposed()) {
                return;
            }
            action.run();
        };
        if (observeScheduler != null) {
            observeScheduler.execute(guarded);
        } else {
            guarded.run();
        }
    }
}
