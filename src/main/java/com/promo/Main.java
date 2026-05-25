package com.promo;

public class Main {
    public static void main(String[] args) {
        System.out.println("=== RxJava Demo ===\n");

        Observable.just(1, 2, 3, 4, 5, 6, 7, 8)
                .subscribeOn(Schedulers.computation())
                .observeOn(Schedulers.io())
                .filter(x -> x % 2 == 0)
                .map(x -> x * 10)
                .flatMap(x -> Observable.just(x + 1, x + 2))
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                        System.out.println("onNext: " + item + " | Thread: " + Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("Ошибка: " + t.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("=== onComplete! ===");
                    }
                });

        try {
            Thread.sleep(1500);
        } catch (InterruptedException ignored) {}
    }
}