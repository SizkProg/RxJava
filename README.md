# Курсовая работа 2 — Собственная реализация RxJava

**Дисциплина:** Многопоточное и асинхронное программирование на Java

**Студент:** Монич Никита

## Описание проекта

Я реализовал упрощённую версию реактивной библиотеки **RxJava** с поддержкой основных операторов, планировщиков и асинхронного выполнения.

## Структура проекта
```
RxJava/
├── pom.xml
├── src/
│   ├── main/
│   │   └── java/
│   │       └── com/
│   │           └── promo/
│   │               ├── Observable.java
│   │               ├── Observer.java
│   │               ├── Disposable.java
│   │               ├── Scheduler.java
│   │               ├── Schedulers.java
│   │               ├── IOThreadScheduler.java
│   │               ├── ComputationScheduler.java
│   │               ├── SingleThreadScheduler.java
│   │               └── Main.java
│   └── test/
│       └── java/
│           └── com/
│               └── promo/
│                   └── RxTest.java
└── target/
```


## Отчёт

### Архитектура реализованной системы

Система построена на основе паттерна **Observer**.

Класс `Observable` является основным и работает как источник данных. Каждый оператор (`map`, `filter`, `flatMap`) возвращает новый `Observable`, что позволяет строить цепочки обработки данных.

Подписка осуществляется через метод `subscribe(Observer)`. Для отмены подписки используется интерфейс `Disposable`.

### Принципы работы Schedulers

Я реализовал три вида планировщиков:

- **`Schedulers.io()`** — `CachedThreadPool`. Лучше всего подходит для I/O-операций (сеть, файлы, БД).
- **`Schedulers.computation()`** — `FixedThreadPool` с количеством потоков = количеству ядер процессора. Используется для тяжёлых вычислений.
- **`Schedulers.single()`** — один поток. Нужен, когда важна последовательность выполнения.

`subscribeOn()` — определяет поток, в котором будет **выполняться** вся цепочка.  
`observeOn()` — переключает поток для **приёма** результатов (`onNext`, `onError`, `onComplete`).

### Процесс тестирования

Для проверки корректности работы были написаны юнит-тесты (`RxTest.java`) с использованием JUnit 5.

**Протестированные сценарии:**
- Работа базовых операторов (`map`, `filter`, `flatMap`)
- Создание данных через `just()`
- Переключение потоков выполнения (`subscribeOn` + `observeOn`)
- Корректная обработка ошибок
- Вызов `onComplete`

Все основные требования задания покрыты тестами.

### Пример использования

```java
Observable.just(1, 2, 3, 4, 5, 6)
        .subscribeOn(Schedulers.computation())
        .filter(x -> x % 2 == 0)
        .map(x -> x * 10)
        .observeOn(Schedulers.io())
        .flatMap(x -> Observable.just(x + 1, x + 2))
        .subscribe(new Observer<Integer>() {
            @Override
            public void onNext(Integer item) {
                System.out.println("onNext: " + item + " [" + Thread.currentThread().getName() + "]");
            }

            @Override
            public void onError(Throwable t) {
                System.err.println("Ошибка: " + t.getMessage());
            }

            @Override
            public void onComplete() {
                System.out.println("=== Поток завершён ===");
            }
        });
