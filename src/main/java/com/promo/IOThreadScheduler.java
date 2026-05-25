package com.promo;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

class IOThreadScheduler implements Scheduler {
    private final ExecutorService executor = Executors.newCachedThreadPool(r -> {
        Thread t = new Thread(r);
        t.setName("RxIO-" + System.currentTimeMillis() % 1000);
        return t;
    });

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }
}
