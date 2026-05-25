import com.promo.Observable;
import com.promo.Observer;
import com.promo.Schedulers;
import org.junit.jupiter.api.Test;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class RxTest {

    @Test
    void testJustAndMap() {
        List<Integer> result = new ArrayList<>();

        Observable.just(1, 2, 3, 4)
                .map(x -> x * 10)
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                        result.add(item);
                    }

                    @Override
                    public void onError(Throwable t) {
                        fail("Не должно быть ошибки");
                    }

                    @Override
                    public void onComplete() {
                        // ok
                    }
                });

        assertEquals(4, result.size());
        assertTrue(result.containsAll(List.of(10, 20, 30, 40)));
    }

    @Test
    void testFilter() {
        List<Integer> result = new ArrayList<>();

        Observable.just(1, 2, 3, 4, 5, 6)
                .filter(x -> x % 2 == 0)
                .subscribe(new TestObserver<>(result));

        assertEquals(3, result.size());
        assertTrue(result.containsAll(List.of(2, 4, 6)));
    }

    @Test
    void testFlatMap() {
        List<Integer> result = new ArrayList<>();

        Observable.just(1, 2, 3)
                .flatMap(x -> Observable.just(x * 10, x * 100))
                .subscribe(new TestObserver<>(result));

        assertEquals(6, result.size());
        assertTrue(result.containsAll(List.of(10, 100, 20, 200, 30, 300)));
    }

    @Test
    void testSubscribeOnAndObserveOn() throws InterruptedException {
        AtomicReference<String> subscribeThread = new AtomicReference<>("");
        AtomicReference<String> observeThread = new AtomicReference<>("");

        Observable.just(1, 2, 3)
                .subscribeOn(Schedulers.computation())
                .map(x -> {
                    subscribeThread.set(Thread.currentThread().getName());
                    return x;
                })
                .observeOn(Schedulers.io())
                .map(x -> {
                    observeThread.set(Thread.currentThread().getName());
                    return x;
                })
                .subscribe(new TestObserver<>(new ArrayList<>()));

        Thread.sleep(500); // даём время переключить потоки

        assertTrue(subscribeThread.get().contains("Computation") || subscribeThread.get().contains("pool"));
        assertTrue(observeThread.get().contains("RxIO") || observeThread.get().contains("pool"));
    }

    @Test
    void testErrorHandling() {
        List<String> errors = new ArrayList<>();

        Observable.create((Observer<Integer> observer) -> {
                    observer.onNext(1);
                    observer.onNext(2);
                    throw new RuntimeException("Test error");
                })
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) {
                        // ok
                    }

                    @Override
                    public void onError(Throwable t) {
                        errors.add(t.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        fail("Не должно завершиться успешно при ошибке");
                    }
                });

        assertEquals(1, errors.size());
        assertEquals("Test error", errors.get(0));
    }

    @Test
    void testOnComplete() {
        AtomicInteger completeCount = new AtomicInteger(0);

        Observable.just(10, 20, 30)
                .subscribe(new Observer<Integer>() {
                    @Override
                    public void onNext(Integer item) {}

                    @Override
                    public void onError(Throwable t) {
                        fail("Не должно быть ошибки");
                    }

                    @Override
                    public void onComplete() {
                        completeCount.incrementAndGet();
                    }
                });

        assertEquals(1, completeCount.get());
    }

    // Вспомогательный класс для упрощения тестов
    private static class TestObserver<T> implements Observer<T> {
        private final List<T> result;

        public TestObserver(List<T> result) {
            this.result = result;
        }

        @Override
        public void onNext(T item) {
            result.add(item);
        }

        @Override
        public void onError(Throwable t) {
            t.printStackTrace();
        }

        @Override
        public void onComplete() {}
    }
}