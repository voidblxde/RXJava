package rxjava;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

public final class IOThreadScheduler implements Scheduler {

    private static final AtomicInteger THREAD_COUNTER = new AtomicInteger(0);
    private static final IOThreadScheduler INSTANCE = new IOThreadScheduler();
    private final ExecutorService executor = Executors.newCachedThreadPool(r -> {
        Thread thread = new Thread(r);
        thread.setName("rxjava-io-" + THREAD_COUNTER.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    });

    private IOThreadScheduler() {
    }

    public static IOThreadScheduler getInstance() {
        return INSTANCE;
    }

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }
}
