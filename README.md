# RxJava (своя реализация)

Курсовая работа - упрощённая версия RxJava на Java.

## Что нужно для запуска

- Java 17
- Maven

## Сборка и тесты

```bash
mvn test
```

## Запуск демо

```bash
mvn -q compile exec:java -Dexec.mainClass="rxjava.demo.Demo"
```

Отчёт по работе - в файле [REPORT.md](REPORT.md).

## Что реализовано

- `Observer`, `Observable`, `Disposable`
- операторы `map`, `filter`, `flatMap`
- планировщики IO, Computation, Single
- `subscribeOn`, `observeOn`
