package rxjava;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;

final class CompositeDisposable implements Disposable {

    private final List<Disposable> disposables = new CopyOnWriteArrayList<>();
    private final AtomicBoolean disposed = new AtomicBoolean(false);

    void add(Disposable disposable) {
        if (disposable == null || disposable.isDisposed()) {
            return;
        }
        if (disposed.get()) {
            disposable.dispose();
            return;
        }
        disposables.add(disposable);
    }

    @Override
    public void dispose() {
        if (!disposed.compareAndSet(false, true)) {
            return;
        }
        for (Disposable disposable : disposables) {
            disposable.dispose();
        }
        disposables.clear();
    }

    @Override
    public boolean isDisposed() {
        return disposed.get();
    }
}
