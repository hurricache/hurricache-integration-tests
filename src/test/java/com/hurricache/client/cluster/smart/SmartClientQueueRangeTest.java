package com.hurricache.client.cluster.smart;

import com.hurricache.TestBaseCluster;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.Mode;
import com.hurricache.client.intf.Variant;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * SmartClient tests for Queue batch range operations:
 * pushTail with a batch, pop N from the head (FIFO), peek range without removal,
 * mid-range pop, reverse return order and MASTER -> BACKUP replication of batch pops.
 */
public class SmartClientQueueRangeTest extends TestBaseCluster {

    private List<Variant> items(String prefix, int count) {
        return IntStream.rangeClosed(1, count).mapToObj(i -> v(prefix + i)).collect(Collectors.toList());
    }

    private List<String> toStrings(List<Variant> variants) {
        return variants.stream().map(this::str).collect(Collectors.toList());
    }

    private String debugCall(Callable<?> call) {
        try {
            return String.valueOf(call.call());
        } catch (Exception e) {
            return "ERROR " + e;
        }
    }

    // =========================================================================
    // 1. BATCH POP FROM HEAD (FIFO)
    // =========================================================================

    @Test
    @DisplayName("popQueueHead pops N oldest elements in FIFO order")
    void testPopNFromHeadFifo() throws ExecutionException, InterruptedException {
        String key = "queue_popn_fifo_" + UUID.randomUUID();

        KeyHintData hint = client.createQueue(key, items("q", 10)).get();
        assertNotNull(hint);
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key, hint).get()
                && client.setMode(Mode.MASTER).containsKey(key, hint).get());

        List<Variant> popped = client.setMode(Mode.MASTER).popQueueHead(key, hint, 3).get();
        assertEquals(List.of("q1", "q2", "q3"), toStrings(popped));

        Integer size = client.setMode(Mode.MASTER).getSize(key, hint).get();
        assertEquals(7, size);

        Variant head = client.setMode(Mode.MASTER).peekHead(key, hint).get();
        assertEquals("q4", str(head));
    }

    @Test
    @DisplayName("popQueueHead with count above size drains the queue")
    void testPopNMoreThanSizeDrains() throws ExecutionException, InterruptedException {
        String key = "queue_popn_drain_" + UUID.randomUUID();

        KeyHintData hint = client.createQueue(key, items("d", 3)).get();
        assertNotNull(hint);
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key, hint).get()
                && client.setMode(Mode.MASTER).containsKey(key, hint).get());

        List<Variant> popped = client.setMode(Mode.MASTER).popQueueHead(key, hint, 10).get();
        assertEquals(List.of("d1", "d2", "d3"), toStrings(popped));

        Integer size = client.setMode(Mode.MASTER).getSize(key, hint).get();
        assertEquals(0, size);
    }

    @Test
    @DisplayName("popQueueHead on an empty queue returns an empty list")
    void testPopFromEmptyQueue() throws ExecutionException, InterruptedException {
        String key = "queue_popn_empty_" + UUID.randomUUID();

        KeyHintData hint = client.createQueue(key).get();
        assertNotNull(hint);
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());
        List<Variant> popped = client.setMode(Mode.MASTER).popQueueHead(key, hint, 5).get();
        assertNotNull(popped);
        assertTrue(popped.isEmpty());
    }

    // =========================================================================
    // 2. PEEK RANGE WITHOUT REMOVAL
    // =========================================================================

    @Test
    @DisplayName("getQueueElementsInRange peeks a window without removing elements")
    void testPeekRangeDoesNotRemove() throws ExecutionException, InterruptedException {
        String key = "queue_peek_" + UUID.randomUUID();

        KeyHintData hint = client.createQueue(key, items("p", 5)).get();
        assertNotNull(hint);
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key, hint).get()
                && client.setMode(Mode.MASTER).containsKey(key, hint).get());

        List<Variant> window = client.setMode(Mode.MASTER).getQueueElementsInRange(key, hint, 1, 3, false).get();
        assertEquals(List.of("p2", "p3", "p4"), toStrings(window));

        Integer size = client.setMode(Mode.MASTER).getSize(key, hint).get();
        assertEquals(5, size);

        // the same window is readable on BACKUP
        window = client.setMode(Mode.BACKUP).getQueueElementsInRange(key, hint, 1, 3, false).get();
        assertEquals(List.of("p2", "p3", "p4"), toStrings(window));
    }

    // =========================================================================
    // 3. MID-RANGE AND REVERSE POP
    // =========================================================================

    @Test
    @DisplayName("mid-range pop removes exactly [start, end] from the head")
    void testMidRangePop() throws ExecutionException, InterruptedException {
        String key = "queue_midrange_" + UUID.randomUUID();

        KeyHintData hint = client.createQueue(key, items("m", 6)).get();
        assertNotNull(hint);
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());
        List<Variant> popped = client.setMode(Mode.MASTER)
                .getAndDeleteQueueElementsInRange(key, hint, 2, 3, false).get();
        assertEquals(List.of("m3", "m4"), toStrings(popped));
        Thread.sleep(500);
        List<Variant> rest = client.setMode(Mode.MASTER)
                .getQueueElementsInRange(key, hint, 0, -1, false).get();
        assertEquals(List.of("m1", "m2", "m5", "m6"), toStrings(rest));
    }

    @Test
    @DisplayName("reverse pop returns the same head set in reversed order")
    void testReversePopOrder() throws ExecutionException, InterruptedException {
        String key = "queue_reverse_" + UUID.randomUUID();

        KeyHintData hint = client.createQueue(key, items("r", 4)).get();
        assertNotNull(hint);
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());
        // reverse меняет только порядок выдачи: удаляется то же множество с головы
        List<Variant> popped = client.setMode(Mode.MASTER)
                .getAndDeleteQueueElementsInRange(key, hint, 0, 1, true).get();
        assertEquals(List.of("r2", "r1"), toStrings(popped));

        assertEventually(()->client.setMode(Mode.MASTER).getSize(key, hint).get() == 2);

    }

    // =========================================================================
    // 4. PUSH BATCH + POP BATCH REPLICATION
    // =========================================================================

    @Test
    @DisplayName("pushTail batch on MASTER, popQueueHead batch replicates to BACKUP")
    void testPushNPopNReplication() throws ExecutionException, InterruptedException {
        String key = "queue_repl_" + UUID.randomUUID();

        KeyHintData hint = client.createQueue(key).get();
        assertNotNull(hint);
        try {
            waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key, hint).get()
                    && client.setMode(Mode.MASTER).containsKey(key, hint).get());
        } catch (AssertionError e) {
            System.out.println("QUEUE CREATE DEBUG key=" + key + ", hint=" + hint
                    + ", masterExists=" + debugCall(() -> client.setMode(Mode.MASTER).containsKey(key, hint).get())
                    + ", backupExists=" + debugCall(() -> client.setMode(Mode.BACKUP).containsKey(key, hint).get()));
            throw e;
        }
        Integer added;
        try {
            added = client.setMode(Mode.MASTER).pushTail(key, hint, items("i", 5)).get();
        } catch (ExecutionException e) {
            System.out.println("QUEUE PUSH DEBUG key=" + key + ", hint=" + hint
                    + ", masterExists=" + debugCall(() -> client.setMode(Mode.MASTER).containsKey(key, hint).get())
                    + ", backupExists=" + debugCall(() -> client.setMode(Mode.BACKUP).containsKey(key, hint).get())
                    + ", masterSize=" + debugCall(() -> client.setMode(Mode.MASTER).getSize(key, hint).get())
                    + ", backupSize=" + debugCall(() -> client.setMode(Mode.BACKUP).getSize(key, hint).get()));
            throw e;
        }
        assertEquals(5, added);
        waitForCondition(() -> client.setMode(Mode.BACKUP).getSize(key, hint).get() == 5);

        List<Variant> popped = client.setMode(Mode.MASTER).popQueueHead(key, hint, 2).get();
        assertEquals(List.of("i1", "i2"), toStrings(popped));
        waitForCondition(() -> client.setMode(Mode.BACKUP).getSize(key, hint).get() == 3);

        List<Variant> backupRest = client.setMode(Mode.BACKUP)
                .getQueueElementsInRange(key, hint, 0, -1, false).get();
        assertEquals(List.of("i3", "i4", "i5"), toStrings(backupRest));
    }

    // =========================================================================
    // 5. NO-HINT POP (reroute path)
    // =========================================================================

    @Test
    @DisplayName("popQueueHead without hint reroutes to the owner and pops in FIFO order")
    void testPopNWithoutHint() throws ExecutionException, InterruptedException {
        String key = "queue_popn_nohint_" + UUID.randomUUID();

        KeyHintData hint = client.createQueue(key, items("n", 4)).get();
        assertNotNull(hint);
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key, hint).get()
                && client.setMode(Mode.MASTER).containsKey(key, hint).get());


        assertEventually(() -> List.of("n1", "n2").equals(toStrings(client.setMode(Mode.MASTER).popQueueHead(key, 2).get())));
        assertEventually(() -> client.setMode(Mode.MASTER).getSize(key, hint).get() == 2);
    }
}