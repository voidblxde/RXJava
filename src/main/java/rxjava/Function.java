package rxjava;

@FunctionalInterface
public interface Function<T, R> {

    R apply(T t) throws Throwable;
}
