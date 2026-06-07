package rxjava;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;

public final class ComputationScheduler implements Scheduler {

    private static final AtomicInteger THREAD_COUNTER = new AtomicInteger(0);
    private static final int POOL_SIZE = Runtime.getRuntime().availableProcessors();
    private static final ComputationScheduler INSTANCE = new ComputationScheduler();
    private final ExecutorService executor = Executors.newFixedThreadPool(POOL_SIZE, r -> {
        Thread thread = new Thread(r);
        thread.setName("rxjava-computation-" + THREAD_COUNTER.incrementAndGet());
        thread.setDaemon(true);
        return thread;
    });

    private ComputationScheduler() {
    }

    public static ComputationScheduler getInstance() {
        return INSTANCE;
    }

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }
}
