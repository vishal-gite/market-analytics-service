package com.marketanalytics.pricing.service;

import com.marketanalytics.pricing.blackscholes.BlackScholesFormula;
import com.marketanalytics.pricing.blackscholes.BlackScholesFormula.Input;
import com.marketanalytics.pricing.iv.BrentImpliedVolatilitySolver;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import java.lang.management.ManagementFactory;
import java.util.Arrays;
import java.util.Locale;
import java.util.function.IntToDoubleFunction;
import static com.marketanalytics.pricing.model.PricingModelType.*;
import static org.junit.jupiter.api.Assertions.assertTrue;

@EnabledIfSystemProperty(named = "s2.batch2.benchmark", matches = "true")
class EuropeanKernelLoadTest {
    private static volatile double sink;

    @Test
    void measurePreparedMixedOptionRequests() {
        var solver = new BrentImpliedVolatilitySolver(100, 1e-6, 0, 5);
        var inputs = new Input[512];
        var models = new BlackScholesFormula.Prepared[inputs.length];
        var targets = new double[inputs.length];
        var ivTargets = new double[inputs.length];
        for (int i = 0; i < inputs.length; i++) {
            inputs[i] = new Input(i % 3 == 0 ? BLACK_76 : BLACK_SCHOLES_MERTON, (i & 1) == 0,
                    26000 + i * 3, 26800, i % 11 == 0 ? 1.0 / (365 * 24) : 7.0 / 365, .065, .01);
            models[i] = BlackScholesFormula.prepare(inputs[i]);
            targets[i] = models[i].price(vol(i));
            ivTargets[i] = Math.min(models[i].upper() - .003, Math.max(targets[i], models[i].lower() + .003));
        }
        profile("price", 512, i -> models[i].price(vol(i)));
        profile("price-eight-greeks", 512, i -> {
            var value = models[i].evaluate(vol(i));
            var g = value.greeks();
            return value.price() + g.delta() + g.gamma() + g.theta() + g.vega() + g.rho() + g.vanna() + g.volga() + g.charm();
        });
        profile("iv", 128, i -> solver.solve(inputs[i], ivTargets[i]).iterations());
        profile("three-iv-trials", 128, i -> solver.solve(inputs[i], ivTargets[i] - .001).iterations()
                + solver.solve(inputs[i], ivTargets[i]).iterations() + solver.solve(inputs[i], ivTargets[i] + .001).iterations());
        int[] iterations = new int[inputs.length];
        for (int i = 0; i < inputs.length; i++) iterations[i] = solver.solve(inputs[i], ivTargets[i]).iterations();
        Arrays.sort(iterations);
        System.out.printf("IV_ITERATIONS p50=%d p95=%d max=%d%n", iterations[255], iterations[486], iterations[511]);
    }

    private static double vol(int i) { return .10 + (i % 41) * .01; }

    private static void profile(String name, int group, IntToDoubleFunction operation) {
        for (int i = 0; i < 600; i++) sink = runGroup(group, i, operation);
        var bean = (com.sun.management.ThreadMXBean) ManagementFactory.getThreadMXBean();
        long id = Thread.currentThread().threadId();
        long allocated = bean.getThreadAllocatedBytes(id);
        long cpu = bean.getCurrentThreadCpuTime();
        long[] samples = new long[600];
        double sum = 0;
        for (int i = 0; i < samples.length; i++) {
            long start = System.nanoTime();
            sum += runGroup(group, i, operation);
            samples[i] = System.nanoTime() - start;
        }
        long allocatedAfter = bean.getThreadAllocatedBytes(id);
        long cpuAfter = bean.getCurrentThreadCpuTime();
        sink = sum;
        assertTrue(Double.isFinite(sink));
        long elapsed = Arrays.stream(samples).sum();
        Arrays.sort(samples);
        double count = samples.length * group;
        System.out.printf(Locale.ROOT, "KERNEL %s ops/s=%.0f p50-group-us=%.2f p99-group-us=%.2f bytes/op=%.2f cpu-ms=%.2f%n",
                name, count * 1e9 / elapsed, samples[299] / 1000., samples[593] / 1000.,
                (allocatedAfter - allocated) / count, (cpuAfter - cpu) / 1e6);
    }

    private static double runGroup(int group, int offset, IntToDoubleFunction operation) {
        double total = 0;
        for (int j = 0; j < group; j++) total += operation.applyAsDouble((offset + j) & 511);
        return total;
    }
}
