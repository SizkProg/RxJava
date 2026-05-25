package com.promo;

import java.util.concurrent.*;

public class Schedulers {

    public static Scheduler io() {
        return new IOThreadScheduler();
    }

    public static Scheduler computation() {
        return new ComputationScheduler();
    }

    public static Scheduler single() {
        return new SingleThreadScheduler();
    }
}
