package com.hurricache.client.cluster.migration;

import com.hurricache.client.cluster.stress.BaseClusterStressTest;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.Variant;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.io.IOException;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicIntegerArray;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicLongArray;
import java.util.concurrent.locks.LockSupport;

/**
 * Long-running cluster stability probe for node restart / node addition / migration events.
 * <p>
 * Runs a paced (~50K ops/s default) workload forever — stop it manually (Ctrl+C).
 * The test knows exactly what it wrote and continuously verifies the cache against
 * that reference model:
 * <ul>
 *   <li>version keys — every update bumps a per-key version and writes it into the value;
 *       a read returning an older version means lost acknowledged writes;</li>
 *   <li>counter keys — atomic add(+1); the expected sum is tracked client-side;
 *       a value below the high-water mark means lost acknowledged increments.</li>
 * </ul>
 * Every {@code hc.report.sec} seconds a line with latency percentiles, error counts by
 * gRPC status code and loss counters is printed and appended to a CSV log.
 * Note the restart time of the node yourself — correlate it with the timestamps.
 * <p>
 * Knobs (system properties): hc.keys (10000), hc.rate (50000), hc.report.sec (60),
 * hc.inflight (512).
 */
public abstract class BaseClusterMigrationTest extends BaseClusterStressTest {

    /** Keys must outlive the run; 2 h TTL lets the server clean up test data afterwards. */
    @Override
    protected java.time.Duration getTestTtl() {
        return java.time.Duration.ofHours(2);
    }

    /** Profile mix, must sum to 1.0. */
    protected abstract double updateWeight();
    protected abstract double addWeight();
    protected abstract double getWeight();

    protected static final int KEYSPACE = Integer.getInteger("hc.keys", 10_000);
    protected static final double TARGET_RATE = Double.parseDouble(System.getProperty("hc.rate", "50000"));
    protected static final int REPORT_INTERVAL_SEC = Integer.getInteger("hc.report.sec", 60);
    protected static final int IN_FLIGHT = Integer.getInteger("hc.inflight", 512);
    protected static final int VERIFIER_THREADS = 2;

    /** Self-contained traffic metrics (the stress harness keeps its own package-private). */
    static class Metrics {
        final AtomicLong ops = new AtomicLong(0);
        final AtomicLong errors = new AtomicLong(0);
        final AtomicLong latencySumNanos = new AtomicLong(0);
        final AtomicLong latencyMaxNanos = new AtomicLong(0);
        final AtomicLongArray buckets = new AtomicLongArray(BUCKET_BOUNDS_US.length + 1);

        void record(long latencyNanos, Throwable ex) {
            if (ex != null) {
                errors.incrementAndGet();
                return;
            }
            ops.incrementAndGet();
            latencySumNanos.addAndGet(latencyNanos);
            latencyMaxNanos.accumulateAndGet(latencyNanos, Math::max);
            long us = latencyNanos / 1_000;
            int b = 0;
            while (b < BUCKET_BOUNDS_US.length && us > BUCKET_BOUNDS_US[b]) b++;
            buckets.incrementAndGet(b);
        }
    }

    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss");

    private String[] keys;
    private KeyHintData[] hints;
    private boolean[] counterFamily;
    /** version keys: last reserved version. counter keys: unused. */
    private AtomicLongArray version;
    /** version keys: last acknowledged version. counter keys: acknowledged increment sum. */
    private AtomicLongArray expected;
    /** counter keys: max value ever acknowledged or observed. */
    private AtomicLongArray highWater;
    private AtomicIntegerArray inflight;
    /** 1 while a key is declared lost — avoids re-counting the same missing key every sweep. */
    private AtomicIntegerArray declaredLost;

    private final AtomicLong opSeq = new AtomicLong(0);
    private final AtomicLong lossEvents = new AtomicLong(0);
    private final AtomicLong lostVersions = new AtomicLong(0);
    private final AtomicLong phantomWrites = new AtomicLong(0);
    private final AtomicLong notFoundKeys = new AtomicLong(0);
    private final AtomicLong recoveredKeys = new AtomicLong(0);
    private final AtomicLong verifyChecks = new AtomicLong(0);
    private final AtomicLong pendingOps = new AtomicLong(0);
    private final Map<String, AtomicLong> errorsByCode = new ConcurrentHashMap<>();

    private volatile boolean stopped = false;

    // =========================================================================
    // VALUE MODEL
    // =========================================================================

    private static Variant encode(int keyIdx, long ver) {
        String head = "MIGV:" + keyIdx + ":" + ver + ";";
        byte[] b = new byte[VALUE_SIZE_BYTES];
        byte[] h = head.getBytes(StandardCharsets.ISO_8859_1);
        System.arraycopy(h, 0, b, 0, h.length);
        for (int i = h.length; i < b.length; i++) b[i] = (byte) ('a' + (int) ((keyIdx + ver + i) % 26));
        return Variant.ofBytes(b);
    }

    /** Returns the version embedded in the value, or -1 if the payload is not ours. */
    private static long decodeVersion(Variant v) {
        byte[] b = v.bytesValue();
        String s = new String(b, 0, Math.min(b.length, 64), StandardCharsets.ISO_8859_1);
        if (!s.startsWith("MIGV:")) return -1;
        int sep = s.indexOf(';');
        if (sep < 0) return -1;
        return Long.parseLong(s.substring(s.lastIndexOf(':') + 1, sep));
    }

    private boolean isCounter(int i) {
        return counterFamily[i];
    }

    // =========================================================================
    // ENGINE
    // =========================================================================

    protected void runEngine(String profileName) throws Exception {
        createKeyspaces();
        PrintWriter csv = openCsv(profileName);
        Metrics traffic = new Metrics();

        Semaphore semaphore = new Semaphore(IN_FLIGHT);
        CountDownLatch workers = new CountDownLatch(THREAD_COUNT);
        CountDownLatch stopLatch = new CountDownLatch(1);
        CountDownLatch doneLatch = new CountDownLatch(1);
        // надёжная остановка без сигналов: появление файла logs/STOP (surefire не пробрасывает Ctrl+C в форк)
        Path stopFile = Path.of(System.getProperty("hc.stopfile", "logs/STOP"));
        Files.deleteIfExists(stopFile);
        Thread stopWatcher = new Thread(() -> {
            while (!stopped) {
                try {
                    if (Files.exists(stopFile)) {
                        System.out.println("[migration] stop file detected, shutting down");
                        stopped = true;
                        stopLatch.countDown();
                        return;
                    }
                    Thread.sleep(1000);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }, "migration-stopwatch");
        stopWatcher.setDaemon(true);
        stopWatcher.start();
        ScheduledExecutorService reporter = Executors.newSingleThreadScheduledExecutor();
        var verifierPool = Executors.newFixedThreadPool(VERIFIER_THREADS);

        long startNanos = System.nanoTime();
        long intervalNanos = (long) (1_000_000_000.0 / TARGET_RATE);

        reporter.scheduleAtFixedRate(
                () -> report(profileName, csv, traffic), REPORT_INTERVAL_SEC, REPORT_INTERVAL_SEC, TimeUnit.SECONDS);

        for (int t = 0; t < VERIFIER_THREADS; t++) {
            final int vid = t;
            verifierPool.submit(() -> {
                int i = vid;
                while (!stopped) {
                    verifyKey(i);
                    i += VERIFIER_THREADS;
                    if (i >= keys.length) i = vid;
                }
            });
        }

        for (int t = 0; t < THREAD_COUNT; t++) {
            final int tid = t;
            threadPool.submit(() -> {
                try {
                    while (!stopped) {
                        long seq = opSeq.getAndIncrement();
                        pace(startNanos, seq, intervalNanos);
                        semaphore.acquire();
                        long opStart = System.nanoTime();
                        try {
                            dispatch(tid, traffic, semaphore, opStart);
                        } catch (Exception e) {
                            semaphore.release();
                            recordError(e);
                            traffic.record(System.nanoTime() - opStart, e);
                        }
                    }
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                } finally {
                    workers.countDown();
                }
            });
        }

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            stopped = true;
            stopLatch.countDown();
            try {
                // JVM выходит по завершении хуков — ждём, пока основной поток досчитает сверку
                doneLatch.await();
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }, "migration-stop"));

        System.out.printf("[%s] started, rate=%.0f ops/s, keys=%d, report every %ds. Stop manually (Ctrl+C).%n",
                profileName, TARGET_RATE, keys.length, REPORT_INTERVAL_SEC);
        workers.await();
        stopLatch.await(); // ждём ручную остановку

        // Финальная сверка: записи остановлены, дрейним очередь репликации и сверяем всё с эталоном
        reporter.shutdownNow();
        verifierPool.shutdownNow();
        verifierPool.awaitTermination(10, TimeUnit.SECONDS);
        waitForPendingOps();
        System.out.printf("[%s] writes stopped, draining replication 5s before reconciliation...%n", profileName);
        Thread.sleep(5000);
        reconcile(profileName, csv);
        report(profileName, csv, traffic);
        summary(profileName, csv, traffic, startNanos);
        doneLatch.countDown();
    }

    private void waitForPendingOps() {
        long deadline = System.nanoTime() + 30_000_000_000L;
        while (pendingOps.get() > 0 && System.nanoTime() < deadline) {
            LockSupport.parkNanos(100_000_000L);
        }
    }

    /** Полная сверка эталона с содержимым кэша — запускается после остановки записей и дрейна репликации. */
    private void reconcile(String profile, PrintWriter csv) {
        long exact = 0, lost = 0, lostSum = 0, phantom = 0, missing = 0, readErrors = 0;
        for (int i = 0; i < keys.length; i++) {
            try {
                Variant v = client.get(keys[i], hints[i]).get();
                if (isCounter(i)) {
                    long av = v.longValue();
                    long ev = expected.get(i);
                    if (av == ev) exact++;
                    else if (av < ev) { lost++; lostSum += ev - av; }
                    else phantom++;
                } else {
                    long av = decodeVersion(v);
                    long ev = expected.get(i);
                    if (av == ev) exact++;
                    else if (av < ev) { lost++; lostSum += ev - av; }
                    else phantom++;
                }
            } catch (Exception e) {
                if (isNotFound(e)) missing++; else readErrors++;
            }
        }
        String line = String.format(
                "FINAL RECONCILIATION | keys=%d exact=%d lost=%d (versions=%d) phantom=%d missing=%d readErrors=%d",
                keys.length, exact, lost, lostSum, phantom, missing, readErrors);
        System.out.println("[" + profile + "] " + line);
        csv.println(line);
        csv.flush();
    }

    private void createKeyspaces() throws Exception {
        int n = KEYSPACE;
        keys = new String[n];
        hints = new KeyHintData[n];
        counterFamily = new boolean[n];
        version = new AtomicLongArray(n);
        expected = new AtomicLongArray(n);
        highWater = new AtomicLongArray(n);
        inflight = new AtomicIntegerArray(n);
        declaredLost = new AtomicIntegerArray(n);

        // уникальный префикс на запуск — данные прошлых прогонов не мешают create
        String prefix = "mig_" + LocalDateTime.now().format(DateTimeFormatter.ofPattern("MMddHHmmss")) + "_";
        Keyspace ks = createKeyspace(prefix, n, i -> {
            boolean counter = (i % 2) == 1;
            counterFamily[i] = counter;
            if (counter) {
                expected.set(i, 0);
                highWater.set(i, 0);
                return Variant.ofLong(0);
            }
            version.set(i, 1);
            expected.set(i, 1);
            return encode(i, 1);
        });
        System.arraycopy(ks.keys, 0, keys, 0, n);
        System.arraycopy(ks.hints, 0, hints, 0, n);
    }

    private void dispatch(int tid, Metrics traffic, Semaphore semaphore, long opStart) {
        double r = ThreadLocalRandom.current().nextDouble();
        double uw = updateWeight();
        double aw = addWeight();

        CompletableFuture<?> f;
        if (r < uw) {
            // version keys are written single-writer-per-key: worker tid owns its partition
            int idx = pickVersionKey(tid);
            f = doUpdate(idx);
        } else if (r < uw + aw) {
            f = doAdd(pickCounterKey());
        } else {
            int idx = ThreadLocalRandom.current().nextInt(keys.length);
            f = client.get(keys[idx], hints[idx]);
        }
        pendingOps.incrementAndGet();
        f.whenComplete((res, ex) -> {
            pendingOps.decrementAndGet();
            semaphore.release();
            if (ex != null) recordError(ex);
            traffic.record(System.nanoTime() - opStart, ex);
        });
    }

    private int pickVersionKey(int tid) {
        // even indexes are version keys; worker tid owns (i/2) % THREAD_COUNT == tid
        int perThread = (keys.length / 2 + THREAD_COUNT - 1) / THREAD_COUNT;
        int slot = ThreadLocalRandom.current().nextInt(perThread);
        int i = (tid * perThread + slot) * 2;
        return i < keys.length ? i : (tid % (keys.length / 2)) * 2;
    }

    private int pickCounterKey() {
        return ThreadLocalRandom.current().nextInt(keys.length / 2) * 2 + 1;
    }

    private CompletableFuture<?> doUpdate(int idx) {
        long v = version.incrementAndGet(idx);
        Variant val = encode(idx, v);
        inflight.incrementAndGet(idx);
        return client.replace(keys[idx], hints[idx], val).whenComplete((res, ex) -> {
            inflight.decrementAndGet(idx);
            if (ex == null) {
                expected.set(idx, v);
            } else {
                // reservation rolled back; if the write actually landed, the verifier
                // will see a newer value and count it as a phantom write
                version.decrementAndGet(idx);
            }
        });
    }

    private CompletableFuture<?> doAdd(int idx) {
        return client.add(keys[idx], hints[idx], 1L).whenComplete((res, ex) -> {
            if (ex == null) {
                long e = expected.incrementAndGet(idx);
                highWater.accumulateAndGet(idx, e, Math::max);
            }
            // not acknowledged — assumed not applied; phantom detection is the verifier's job
        });
    }

    /** Extracts the gRPC status code name, or the exception class for non-gRPC failures. */
    private static String errorCode(Throwable ex) {
        Throwable c = ex;
        while ((c instanceof java.util.concurrent.CompletionException
                || c instanceof java.util.concurrent.ExecutionException) && c.getCause() != null) {
            c = c.getCause();
        }
        return (c instanceof StatusRuntimeException sre)
                ? sre.getStatus().getCode().name()
                : c.getClass().getSimpleName();
    }

    private static boolean isNotFound(Throwable ex) {
        return "NOT_FOUND".equals(errorCode(ex));
    }

    // =========================================================================
    // VERIFICATION
    // =========================================================================

    private void verifyKey(int i) {
        if (isCounter(i)) {
            verifyCounter(i);
        } else {
            verifyVersion(i);
        }
    }

    private void verifyVersion(int i) {
        if (inflight.get(i) > 0) return; // a write is in flight — cannot judge yet
        Variant v;
        try {
            v = client.get(keys[i], hints[i]).get();
        } catch (Exception e) {
            if (isNotFound(e)) { // a created key is gone — acknowledged data lost
                if (declaredLost.compareAndSet(i, 0, 1)) {
                    notFoundKeys.incrementAndGet();
                    lossEvents.incrementAndGet();
                }
                expected.set(i, 0);
                version.set(i, 0);
            }
            // other read failures during failover are counted by the traffic metrics
            return;
        }
        verifyChecks.incrementAndGet();
        if (v == null) return;
        if (declaredLost.getAndSet(i, 0) == 1) recoveredKeys.incrementAndGet();
        long av = decodeVersion(v);
        if (av < 0) return;
        long ev = expected.get(i);
        if (av < ev) {
            lostVersions.addAndGet(ev - av);
            lossEvents.incrementAndGet();
            expected.set(i, av); // resync: the older value is now authoritative
            version.set(i, av);
        } else if (av > ev) {
            phantomWrites.incrementAndGet();
            expected.set(i, av);
            version.set(i, av);
        }
    }

    private void verifyCounter(int i) {
        Variant v;
        try {
            v = client.get(keys[i], hints[i]).get();
        } catch (Exception e) {
            if (isNotFound(e)) {
                if (declaredLost.compareAndSet(i, 0, 1)) {
                    notFoundKeys.incrementAndGet();
                    lossEvents.incrementAndGet();
                }
                expected.set(i, 0);
                highWater.set(i, 0);
            }
            return;
        }
        verifyChecks.incrementAndGet();
        if (v == null) return;
        if (declaredLost.getAndSet(i, 0) == 1) recoveredKeys.incrementAndGet();
        long av = v.longValue();
        long hw = highWater.get(i);
        if (av < hw) {
            lostVersions.addAndGet(hw - av);
            lossEvents.incrementAndGet();
            expected.set(i, av);
            highWater.set(i, av);
        } else {
            long ev = expected.get(i);
            if (av > ev) { // a failed increment actually landed
                phantomWrites.incrementAndGet();
                expected.set(i, av);
            }
            highWater.accumulateAndGet(i, av, Math::max);
        }
    }

    // =========================================================================
    // REPORTING
    // =========================================================================

    private void recordError(Throwable ex) {
        errorsByCode.computeIfAbsent(errorCode(ex), k -> new AtomicLong(0)).incrementAndGet();
    }

    private long[] prevBuckets;
    private long prevOps, prevErrors, prevLatencySum;

    private synchronized void report(String profile, PrintWriter csv, Metrics m) {
        long ops = m.ops.get();
        long errors = m.errors.get();
        long latencySum = m.latencySumNanos.get();

        long[] buckets = new long[m.buckets.length()];
        for (int b = 0; b < buckets.length; b++) buckets[b] = m.buckets.get(b);

        long dOps = ops - prevOps;
        long dErr = errors - prevErrors;
        long dLat = latencySum - prevLatencySum;
        long[] dBuckets = new long[buckets.length];
        if (prevBuckets != null) {
            for (int b = 0; b < buckets.length; b++) dBuckets[b] = buckets[b] - prevBuckets[b];
        } else {
            System.arraycopy(buckets, 0, dBuckets, 0, buckets.length);
        }
        prevOps = ops;
        prevErrors = errors;
        prevLatencySum = latencySum;
        prevBuckets = buckets;

        double avgUs = dOps > 0 ? dLat / 1_000.0 / dOps : 0;
        String ts = LocalDateTime.now().format(TS);
        String errCodes = errorsByCode.isEmpty() ? "-" :
                errorsByCode.entrySet().stream()
                        .sorted((a, b) -> Long.compare(b.getValue().get(), a.getValue().get()))
                        .map(e -> e.getKey() + "=" + e.getValue().get())
                        .reduce((a, b) -> a + "," + b).orElse("-");

        String line = String.format(
                "%s | ops=%d err=%d rate=%.0f/s | us avg=%.1f p50=%s p95=%s p99=%s max=%d | loss events=%d versions=%d phantom=%d notfound=%d recovered=%d | codes %s",
                ts, dOps, dErr, dOps / (double) REPORT_INTERVAL_SEC, avgUs,
                fmtBound(percentile(dBuckets, dOps, 0.50)), fmtBound(percentile(dBuckets, dOps, 0.95)),
                fmtBound(percentile(dBuckets, dOps, 0.99)), m.latencyMaxNanos.get() / 1_000,
                lossEvents.get(), lostVersions.get(), phantomWrites.get(), notFoundKeys.get(), recoveredKeys.get(), errCodes);
        System.out.println("[" + profile + "] " + line);
        csv.println(line);
        csv.flush();
    }

    private void summary(String profile, PrintWriter csv, Metrics m, long startNanos) {
        double elapsed = (System.nanoTime() - startNanos) / 1_000_000_000.0;
        String line = String.format(
                "TOTAL %.0fs | ops=%d errors=%d avg rate=%.0f/s | loss events=%d versions=%d phantom=%d notfound=%d | verify checks=%d",
                elapsed, m.ops.get(), m.errors.get(), m.ops.get() / elapsed,
                lossEvents.get(), lostVersions.get(), phantomWrites.get(), notFoundKeys.get(), verifyChecks.get());
        System.out.println("[" + profile + "] " + line);
        csv.println(line);
        csv.flush();
        csv.close();
    }

    private static long percentile(long[] buckets, long total, double p) {
        if (total <= 0) return 0;
        long threshold = (long) Math.ceil(total * p);
        long cumulative = 0;
        for (int b = 0; b < buckets.length; b++) {
            cumulative += buckets[b];
            if (cumulative >= threshold) {
                return b < BUCKET_BOUNDS_US.length ? BUCKET_BOUNDS_US[b] : -1;
            }
        }
        return -1;
    }

    private PrintWriter openCsv(String profile) throws IOException {
        Path dir = Path.of("logs");
        Files.createDirectories(dir);
        String name = "migration-" + profile + "-" +
                LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss")) + ".log";
        Path p = dir.resolve(name);
        System.out.println("[migration] log file: " + p.toAbsolutePath());
        return new PrintWriter(Files.newBufferedWriter(p, StandardCharsets.UTF_8));
    }

    private static void pace(long startNanos, long seq, long intervalNanos) {
        long target = startNanos + seq * intervalNanos;
        long delay = target - System.nanoTime();
        if (delay > 0) {
            LockSupport.parkNanos(delay);
        }
    }
}
