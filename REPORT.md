# Отчёт: реализация библиотеки RxJava

## 1. Введение

В этой работе я реализовал свою версию библиотеки RxJava на Java. Основная идея - работа с потоками данных в реактивном стиле: подписка на события, асинхронное выполнение, обработка ошибок и преобразование данных через операторы.

Код лежит в пакете `rxjava`, проект собирается через Maven.

## 2. Архитектура

### Основные классы и интерфейсы

- `Observer<T>` - получает события потока: `onNext`, `onError`, `onComplete`
- `Observable<T>` - сам поток, на который можно подписаться
- `ObservableOnSubscribe<T>` - интерфейс для `Observable.create()`
- `Disposable` - отмена подписки
- `Scheduler` - выполнение задач в нужном потоке
- `Function<T, R>` и `Predicate<T>` - для операторов `map` и `filter`

Схема взаимодействия простая: `Observable` генерирует события, `Observer` их принимает. Операторы (`map`, `filter`, `flatMap`) строятся как новые `Observable`, которые подписываются на предыдущий поток. Планировщики подключаются через `subscribeOn` и `observeOn`.

### Вспомогательные классы

- `SafeObserver` - обёртка над наблюдателем. Проверяет, не отменена ли подписка, не даёт вызвать `onComplete` после `onError`, и при `observeOn` отправляет события в нужный поток.
- `SubscriptionDisposable` - флаг отмены на `AtomicBoolean`.
- `CompositeDisposable` - собирает несколько подписок вместе, нужен для `flatMap`.

### Как работает Observable

1. Поток создаётся через `create()` или `just()`.
2. При `subscribe()` создаётся `Disposable` и `SafeObserver`.
3. Подписка на источник идёт в текущем потоке или в потоке из `subscribeOn`.
4. События доходят до наблюдателя через `SafeObserver`, а при `observeOn` - через планировщик.

### Операторы

**map** - преобразует каждый элемент. Если в маппере вылетает исключение, оно уходит в `onError`.

**filter** - пропускает элементы, которые прошли проверку предиката. Ошибка в предикате тоже идёт в `onError`.

**flatMap** - для каждого элемента создаёт внутренний `Observable` и сливает результаты в один поток. `onComplete` срабатывает, когда завершились и основной поток, и все внутренние.

## 3. Schedulers

### Интерфейс

```java
public interface Scheduler {
    void execute(Runnable task);
}
```

### Три реализации

**IOThreadScheduler** - `CachedThreadPool`. Беру для сетевых запросов, чтения файлов, работы с БД. Потоки создаются по мере надобности.

**ComputationScheduler** - `FixedThreadPool` размером по числу ядер процессора. Для вычислений, где потоки не должны простаивать в ожидании I/O.

**SingleThreadScheduler** - один поток на всё. Удобно, когда важен порядок обработки.

Доступ к ним через класс `Schedulers`: методы `io()`, `computation()`, `single()`. По смыслу похоже на оригинальный RxJava.

### subscribeOn и observeOn

- `subscribeOn` - в каком потоке запускается подписка на источник (сам `source.subscribe`)
- `observeOn` - в каком потоке вызываются `onNext`, `onError`, `onComplete` у наблюдателя

Пример:

```java
Observable.create(observer -> {
    observer.onNext(loadData());
    observer.onComplete();
})
.subscribeOn(Schedulers.io())       // загрузка в IO-потоке
.observeOn(Schedulers.single())     // обработка в одном потоке
.subscribe(observer);
```

Если коротко: IO - для блокирующих задач, Computation - для параллельных вычислений, Single - когда нужна последовательность без гонок.

## 4. Ошибки и отмена подписки

Ошибки ловятся на разных уровнях:

1. При подписке на источник - исключение из `create` попадает в `onError`
2. В операторах - ошибки из `map`, `filter`, `flatMap` передаются дальше по цепочке
3. В `SafeObserver` - после `onError` повторные `onNext` и `onComplete` игнорируются

`subscribe()` возвращает `Disposable`. После `dispose()` новые события наблюдателю не приходят.

## 5. Тестирование

Тесты на JUnit 5, три файла:

- `ObservableBasicTest` - `create`, `just`, подписка, ошибки, `dispose`
- `OperatorsTest` - `map`, `filter`, `flatMap`, цепочка операторов
- `SchedulerTest` - планировщики, `subscribeOn`, `observeOn`

Что проверял:

1. Поток отдаёт элементы и завершается
2. Ошибка в источнике доходит до `onError`
3. Ошибка в операторе не ломает цепочку молча, а пробрасывается
4. После `dispose()` события больше не приходят
5. `subscribeOn`/`observeOn` реально меняют поток выполнения
6. `flatMap` объединяет внутренние потоки и нормально обрабатывает ошибки

Запуск:

```bash
mvn test
```

## 6. Примеры

Создание и подписка:

```java
Observable.create(observer -> {
    observer.onNext("Hello");
    observer.onComplete();
}).subscribe(new Observer<String>() {
    public void onNext(String item) { System.out.println(item); }
    public void onError(Throwable t) { t.printStackTrace(); }
    public void onComplete() { System.out.println("Done"); }
});
```

map и filter:

```java
Observable.just(1, 2, 3, 4, 5, 6)
    .filter(n -> n % 2 == 0)
    .map(n -> n * 10)
    .subscribe(observer);
// выведет 20, 40, 60
```

flatMap:

```java
Observable.just("user-1", "user-2")
    .flatMap(id -> Observable.just(id + "-post-1", id + "-post-2"))
    .subscribe(observer);
```

Ещё один пример с планировщиками - в классе `rxjava.demo.Demo`.

## 7. Структура проекта

```
RXJava/
  pom.xml
  REPORT.md
  src/main/java/rxjava/
    Observer.java, Observable.java, Disposable.java
    Scheduler.java, IOThreadScheduler.java
    ComputationScheduler.java, SingleThreadScheduler.java
    Schedulers.java, Function.java, Predicate.java
    ObservableOnSubscribe.java, SafeObserver.java
    SubscriptionDisposable.java, CompositeDisposable.java
    demo/Demo.java
  src/test/java/rxjava/
    ObservableBasicTest.java
    OperatorsTest.java
    SchedulerTest.java
```

## 8. Итог

Сделал рабочую реализацию реактивной библиотеки: базовые `Observer` и `Observable`, операторы `map`, `filter`, `flatMap`, три планировщика, `subscribeOn`/`observeOn`, отмена подписки и обработка ошибок. Всё это покрыл тестами.