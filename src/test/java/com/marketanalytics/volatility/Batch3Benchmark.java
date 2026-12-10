package com.marketanalytics.volatility;

import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.Locale;
import java.util.function.Supplier;

public final class Batch3Benchmark {
    private static volatile Object result;
    private Batch3Benchmark() {}

    public static void run(String name, Supplier<?> action) {
        for (int i = 0; i < 1500; i++) result = action.get();
        long[] samples = new long[2000];
        var bean = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        long thread = Thread.currentThread().threadId();
        long bytesBefore = bean.getThreadAllocatedBytes(thread);
        long cpuBefore = bean.getCurrentThreadCpuTime();
        for (int i = 0; i < samples.length; i++) {
            long start = System.nanoTime();
            result = action.get();
            samples[i] = System.nanoTime() - start;
        }
        long cpuAfter = bean.getCurrentThreadCpuTime();
        long bytesAfter = bean.getThreadAllocatedBytes(thread);
        double elapsed = Arrays.stream(samples).sum();
        Arrays.sort(samples);
        System.out.printf(Locale.ROOT,
                "BATCH3 %s ops/s=%.0f p50/p95/p99/p99.9-us=%.2f/%.2f/%.2f/%.2f bytes/op=%.0f cpu-ms=%.2f%n",
                name, samples.length * 1e9 / elapsed, samples[999] / 1e3, samples[1899] / 1e3,
                samples[1979] / 1e3, samples[1997] / 1e3, (bytesAfter - bytesBefore) / (double)samples.length,
                (cpuAfter - cpuBefore) / 1e6);
    }
}
