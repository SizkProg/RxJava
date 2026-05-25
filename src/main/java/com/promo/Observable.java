package com.promo;

import java.util.Arrays;
import java.util.function.*;

public class Observable<T> {

    private final Consumer<Observer<T>> onSubscribe;

    private Observable(Consumer<Observer<T>> onSubscribe) {
        this.onSubscribe = onSubscribe;
    }

    public static <T> Observable<T> create(Consumer<Observer<T>> onSubscribe) {
        return new Observable<>(onSubscribe);
    }

    public static <T> Observable<T> just(T... items) {
        return Observable.create(observer -> {
            try {
                for (T item : items) {
                    observer.onNext(item);
                }
                observer.onComplete();
            } catch (Exception e) {
                observer.onError(e);
            }
        });
    }

    public static <T> Observable<T> fromIterable(Iterable<T> items) {
        return Observable.create(observer -> {
            try {
                for (T item : items) {
                    observer.onNext(item);
                }
                observer.onComplete();
            } catch (Exception e) {
                observer.onError(e);
            }
        });
    }

    public Disposable subscribe(Observer<T> observer) {
        try {
            onSubscribe.accept(observer);
        } catch (Exception e) {
            observer.onError(e);   // ← Вот исправление
        }
        return new Disposable() {
            private boolean disposed = false;
            @Override
            public void dispose() { disposed = true; }
            @Override
            public boolean isDisposed() { return disposed; }
        };
    }

    // === Операторы ===
    public <R> Observable<R> map(Function<T, R> mapper) {
        return Observable.create(observer ->
                subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        try {
                            observer.onNext(mapper.apply(item));
                        } catch (Exception e) {
                            observer.onError(e);
                        }
                    }
                    @Override public void onError(Throwable t) { observer.onError(t); }
                    @Override public void onComplete() { observer.onComplete(); }
                })
        );
    }

    public Observable<T> filter(Predicate<T> predicate) {
        return Observable.create(observer ->
                subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        if (predicate.test(item)) {
                            observer.onNext(item);
                        }
                    }
                    @Override public void onError(Throwable t) { observer.onError(t); }
                    @Override public void onComplete() { observer.onComplete(); }
                })
        );
    }

    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        return Observable.create(observer ->
                subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        try {
                            mapper.apply(item).subscribe(new Observer<R>() {
                                @Override public void onNext(R r) { observer.onNext(r); }
                                @Override public void onError(Throwable t) { observer.onError(t); }
                                @Override public void onComplete() {}
                            });
                        } catch (Exception e) {
                            observer.onError(e);
                        }
                    }
                    @Override public void onError(Throwable t) { observer.onError(t); }
                    @Override public void onComplete() { observer.onComplete(); }
                })
        );
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        return Observable.create(observer ->
                scheduler.execute(() -> subscribe(observer))
        );
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        return Observable.create(observer ->
                subscribe(new Observer<T>() {
                    @Override
                    public void onNext(T item) {
                        scheduler.execute(() -> observer.onNext(item));
                    }
                    @Override
                    public void onError(Throwable t) {
                        scheduler.execute(() -> observer.onError(t));
                    }
                    @Override
                    public void onComplete() {
                        scheduler.execute(observer::onComplete);
                    }
                })
        );
    }
}