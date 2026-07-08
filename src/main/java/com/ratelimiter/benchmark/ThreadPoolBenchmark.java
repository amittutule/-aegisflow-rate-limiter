package com.ratelimiter.benchmark;

import java.lang.management.ManagementFactory;
import com.sun.management.OperatingSystemMXBean;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class ThreadPoolBenchmark {

    public static class RunResult {
        public int taskCount;
        public long rawThreadTimeMs;
        public long threadPoolTimeMs;
        public double rawThreadMemoryMb;
        public double threadPoolMemoryMb;
        public double rawThreadCpuLoad;
        public double threadPoolCpuLoad;
        public int rawThreadOomCount;
    }

    private static final OperatingSystemMXBean osBean = 
        (OperatingSystemMXBean) ManagementFactory.getOperatingSystemMXBean();

    public static RunResult run(int taskCount) {
        RunResult result = new RunResult();
        result.taskCount = taskCount;

        // Perform GC to stabilize memory baseline
        System.gc();
        try { Thread.sleep(200); } catch (InterruptedException ignored) {}

        long startMem = getUsedMemory();

        // 1. Version A: Raw Thread Per Request
        AtomicInteger completedRaw = new AtomicInteger(0);
        AtomicInteger oomCount = new AtomicInteger(0);
        long startTime = System.currentTimeMillis();
        
        Thread[] threads = new Thread[taskCount];
        double totalCpuRaw = 0;
        int cpuMeasurementsRaw = 0;

        for (int i = 0; i < taskCount; i++) {
            try {
                threads[i] = new Thread(() -> {
                    performTask();
                    completedRaw.incrementAndGet();
                });
                threads[i].start();
            } catch (OutOfMemoryError oom) {
                oomCount.incrementAndGet();
            }

            if (i % 100 == 0) {
                double load = osBean.getProcessCpuLoad();
                if (load >= 0) {
                    totalCpuRaw += load;
                    cpuMeasurementsRaw++;
                }
            }
        }

        for (int i = 0; i < taskCount; i++) {
            if (threads[i] != null) {
                try {
                    threads[i].join();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
        }

        result.rawThreadTimeMs = System.currentTimeMillis() - startTime;
        result.rawThreadOomCount = oomCount.get();
        result.rawThreadMemoryMb = (getUsedMemory() - startMem) / (1024.0 * 1024.0);
        result.rawThreadCpuLoad = cpuMeasurementsRaw > 0 ? (totalCpuRaw / cpuMeasurementsRaw) * 100.0 : 0.0;

        // Reset and GC for Version B
        System.gc();
        try { Thread.sleep(200); } catch (InterruptedException ignored) {}
        
        startMem = getUsedMemory();

        // 2. Version B: Fixed Thread Pool
        // Use a pool of size matching available processors * 2
        int poolSize = Runtime.getRuntime().availableProcessors() * 2;
        ExecutorService pool = Executors.newFixedThreadPool(poolSize);
        AtomicInteger completedPool = new AtomicInteger(0);
        startTime = System.currentTimeMillis();

        double totalCpuPool = 0;
        int cpuMeasurementsPool = 0;

        for (int i = 0; i < taskCount; i++) {
            pool.submit(() -> {
                performTask();
                completedPool.incrementAndGet();
            });

            if (i % 100 == 0) {
                double load = osBean.getProcessCpuLoad();
                if (load >= 0) {
                    totalCpuPool += load;
                    cpuMeasurementsPool++;
                }
            }
        }

        pool.shutdown();
        try {
            pool.awaitTermination(60, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        result.threadPoolTimeMs = System.currentTimeMillis() - startTime;
        result.threadPoolMemoryMb = (getUsedMemory() - startMem) / (1024.0 * 1024.0);
        result.threadPoolCpuLoad = cpuMeasurementsPool > 0 ? (totalCpuPool / cpuMeasurementsPool) * 100.0 : 0.0;

        return result;
    }

    private static void performTask() {
        // CPU bound work to simulate task execution
        double val = 0.0;
        for (int i = 0; i < 5000; i++) {
            val += Math.sin(i) * Math.cos(i);
        }
    }

    private static long getUsedMemory() {
        Runtime runtime = Runtime.getRuntime();
        return runtime.totalMemory() - runtime.freeMemory();
    }
}
