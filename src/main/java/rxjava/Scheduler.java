package rxjava;

public interface Scheduler {

    void execute(Runnable task);
}
