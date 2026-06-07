package rxjava;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public final class SingleThreadScheduler implements Scheduler {

    private static final SingleThreadScheduler INSTANCE = new SingleThreadScheduler();
    private final ExecutorService executor = Executors.newSingleThreadExecutor(r -> {
        Thread thread = new Thread(r);
        thread.setName("rxjava-single");
        thread.setDaemon(true);
        return thread;
    });

    private SingleThreadScheduler() {
    }

    public static SingleThreadScheduler getInstance() {
        return INSTANCE;
    }

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }
}
