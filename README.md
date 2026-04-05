# custom-rxjava

Учебный проект по реализации упрощенной версии библиотеки RxJava на Java.

## Автор

Проект выполнил Лесничий Алексей Дмитриевич.

## 1. Назначение проекта

`custom-rxjava` — учебная реализация упрощенной версии RxJava. Цель проекта — показать базовые принципы реактивного программирования:

- поток событий;
- подписку по паттерну Observer;
- преобразование данных через операторы;
- переключение потоков выполнения;
- отмену подписки и освобождение ресурсов;
- корректную передачу ошибок.

Проект реализован как Maven-модуль на Java 17 с unit-тестами на JUnit 5.

## 2. Что реализовано

- `Observer` с методами `onNext`, `onError`, `onComplete`
- `Observable` с `create`, `just`, `fromIterable`, `error`, `subscribe`
- операторы `map`, `filter`, `flatMap`
- `Disposable` и управление отменой подписки
- `Scheduler` и реализации `IOThreadScheduler`, `ComputationScheduler`, `SingleThreadScheduler`
- операторы `subscribeOn` и `observeOn`
- обработка ошибок внутри цепочки
- unit-тесты на JUnit 5

## 3. Архитектура системы

Архитектура построена вокруг нескольких ключевых абстракций:

- `Observable<T>` — источник данных и основа для построения цепочек операторов
- `Observer<T>` — подписчик, который получает элементы, ошибку и сигнал завершения
- `ObservableOnSubscribe<T>` — функциональный интерфейс, задающий логику генерации событий
- `ObservableEmitter<T>` — объект, через который источник отправляет события подписчику
- `Disposable` — интерфейс для отмены подписки
- `Scheduler` — интерфейс для запуска задач в нужном потоке

Схема работы потока:

`Observable.create(...) -> subscribe(...) -> onNext(...) -> onComplete()/onError()`

Каждый оператор (`map`, `filter`, `flatMap`, `subscribeOn`, `observeOn`) создает новый `Observable`, который подписывается на предыдущий и передает события дальше по цепочке.

## 4. Базовые компоненты

### `Observer<T>`

Интерфейс `Observer<T>` содержит три обязательных метода:

- `onNext(T item)` — получение очередного элемента потока
- `onError(Throwable t)` — обработка ошибки
- `onComplete()` — уведомление о завершении потока

### `Observable<T>`

Класс `Observable<T>` поддерживает:

- `create(...)` — создание нового потока
- `subscribe(...)` — подписку наблюдателя
- `just(...)` — создание потока из набора значений
- `fromIterable(...)` — создание потока из коллекции
- `error(...)` — создание потока, завершающегося ошибкой

Подписка возвращает `Disposable`, поэтому пользователь может остановить поток вручную.

### `ObservableEmitter<T>`

`ObservableEmitter<T>` используется внутри `Observable.create(...)`. Он позволяет:

- отправлять элементы через `onNext(...)`
- завершать поток через `onComplete()`
- передавать ошибку через `onError(...)`
- проверять отмену подписки через `isDisposed()`
- регистрировать связанные ресурсы через `addDisposable(...)`

## 5. Операторы преобразования данных

### `map`

Оператор `map(Function<? super T, ? extends R> mapper)` преобразует каждый элемент потока в новое значение.

Пример:

```java
Observable.just(1, 2, 3)
        .map(value -> value * 10);
```

Результат: `10, 20, 30`

### `filter`

Оператор `filter(Predicate<? super T> predicate)` пропускает только те элементы, которые удовлетворяют условию.

Пример:

```java
Observable.just(1, 2, 3, 4)
        .filter(value -> value % 2 == 0);
```

Результат: `2, 4`

### `flatMap`

Оператор `flatMap(Function<? super T, Observable<R>> mapper)` преобразует каждый элемент в новый `Observable`, а затем объединяет результаты в один поток.

Пример:

```java
Observable.just(1, 2)
        .flatMap(value -> Observable.just(value, value * 10));
```

Результат: `1, 10, 2, 20`

`flatMap` поддерживает вложенные потоки, обработку ошибок и отмену подписки.

## 6. Управление подписками

Для управления жизненным циклом подписки реализован интерфейс `Disposable`.

В проекте используются вспомогательные реализации:

- `BooleanDisposable` — простой флаг отмены
- `FutureDisposable` — отмена задачи, запущенной через `ExecutorService`
- `CompositeDisposable` — объединение нескольких подписок в одну группу
- `SequentialDisposable` — замена одной активной задачи другой

Это позволяет корректно останавливать как сам поток, так и связанные асинхронные операции.

## 7. Schedulers

Интерфейс `Scheduler` содержит метод:

```java
Disposable execute(Runnable task);
```

Он запускает задачу в конкретной среде выполнения и возвращает `Disposable`, через который можно отменить задачу.

### Реализованные scheduler-ы

- `IOThreadScheduler` — использует `CachedThreadPool`, подходит для ввода-вывода и задач с ожиданием
- `ComputationScheduler` — использует `FixedThreadPool`, подходит для вычислительных задач
- `SingleThreadScheduler` — использует один поток, подходит для последовательной обработки

Дополнительно реализована фабрика `Schedulers`:

- `Schedulers.io()`
- `Schedulers.computation()`
- `Schedulers.single()`

### `subscribeOn`

`subscribeOn(Scheduler scheduler)` переносит момент подписки и запуск upstream-источника в указанный scheduler.

Это полезно, когда источник сам по себе выполняет тяжелую или блокирующую работу.

### `observeOn`

`observeOn(Scheduler scheduler)` переносит downstream-обработку событий в другой поток.

Это позволяет разделить поток генерации данных и поток их обработки.

### Различия и области применения

- `IOThreadScheduler` стоит использовать для сетевых запросов, работы с файлами и других операций ввода-вывода
- `ComputationScheduler` лучше подходит для расчетов, преобразований и CPU-bound задач
- `SingleThreadScheduler` удобен там, где важны строгий порядок и отсутствие параллельной обработки

## 8. Обработка ошибок

Все ошибки передаются через `onError(Throwable t)`.

Ошибка может возникнуть:

- внутри источника в `Observable.create(...)`
- в функции `map(...)`
- в предикате `filter(...)`
- во внутреннем потоке `flatMap(...)`
- при работе с асинхронными задачами

После передачи ошибки поток завершается, а связанные ресурсы освобождаются.

## 9. Тестирование

Для проверки проекта реализованы unit-тесты на JUnit 5.

Проверяются следующие сценарии:

- базовая подписка и получение значений
- корректная работа `map`
- корректная работа `filter`
- корректная работа `flatMap`
- передача ошибок из источника
- передача ошибок из `map`, `filter` и `flatMap`
- отмена подписки через `Disposable`
- перенос подписки через `subscribeOn`
- перенос обработки через `observeOn`
- выполнение задач на `IOThreadScheduler`, `ComputationScheduler` и `SingleThreadScheduler`

Основные тестовые файлы:

- `src/test/java/com/customrx/ObservableOperatorsTest.java`
- `src/test/java/com/customrx/ObservableSchedulersTest.java`
- `src/test/java/com/customrx/TestObserver.java`

## 10. Структура проекта

- `src/main/java/com/customrx` — код библиотеки
- `src/test/java/com/customrx` — unit-тесты
- `README.md` — описание проекта, архитектуры, тестирования и примеров использования

## 11. Сборка и тесты

```bash
mvn clean test
```

## 12. Примеры использования

### Простой поток

```java
Observable.just(1, 2, 3)
        .subscribe(new Observer<>() {
            @Override
            public void onNext(Integer item) {
                System.out.println(item);
            }

            @Override
            public void onError(Throwable t) {
                t.printStackTrace();
            }

            @Override
            public void onComplete() {
                System.out.println("done");
            }
        });
```

### Цепочка операторов

```java
Observable.just(1, 2, 3, 4)
        .filter(value -> value % 2 == 0)
        .map(value -> value * 10)
        .subscribe(new Observer<>() {
            @Override
            public void onNext(Integer item) {
                System.out.println(item);
            }

            @Override
            public void onError(Throwable t) {
                t.printStackTrace();
            }

            @Override
            public void onComplete() {
                System.out.println("finished");
            }
        });
```

### Работа с потоками выполнения

```java
try (Scheduler io = Schedulers.io();
     Scheduler single = Schedulers.single()) {

    Observable.fromIterable(List.of("a", "b", "c"))
            .subscribeOn(io)
            .observeOn(single)
            .subscribe(new Observer<>() {
                @Override
                public void onNext(String item) {
                    System.out.println(Thread.currentThread().getName() + ": " + item);
                }

                @Override
                public void onError(Throwable t) {
                    t.printStackTrace();
                }

                @Override
                public void onComplete() {
                    System.out.println("complete");
                }
            });
}
```

### `flatMap`

```java
Observable.just(1, 2)
        .flatMap(value -> Observable.just(value, value * 100))
        .subscribe(new Observer<>() {
            @Override
            public void onNext(Integer item) {
                System.out.println(item);
            }

            @Override
            public void onError(Throwable t) {
                t.printStackTrace();
            }

            @Override
            public void onComplete() {
                System.out.println("done");
            }
        });
```

## 13. Вывод

В проекте реализована компактная, но рабочая версия собственной библиотеки в стиле RxJava. Она демонстрирует:

- Observer pattern
- реактивные цепочки операторов
- асинхронное выполнение через scheduler-ы
- отмену подписки через `Disposable`
- обработку ошибок в едином канале `onError`

