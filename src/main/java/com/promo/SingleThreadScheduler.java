package com.promo;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

class SingleThreadScheduler implements Scheduler {
    private final ExecutorService executor = Executors.newSingleThreadExecutor();

    @Override
    public void execute(Runnable task) {
        executor.execute(task);
    }
}
