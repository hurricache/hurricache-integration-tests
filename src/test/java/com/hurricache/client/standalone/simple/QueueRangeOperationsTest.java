package com.hurricache.client.standalone.simple;

import com.hurricache.TestBase;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.Variant;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Standalone tests for Queue batch range operations:
 * pushTail with a batch, pop N from the head (FIFO), peek range without removal,
 * mid-range pop, reverse return order and full drain.
 * Mirrors SmartClientQueueRangeTest for a standalone server.
 */
public class QueueRangeOperationsTest extends TestBase {

    private List<Variant> items(String prefix, int count) {
        return IntStream.rangeClosed(1, count).mapToObj(i -> v(prefix + i)).collect(Collectors.toList());
    }

    private List<String> toStrings(List<Variant> variants) {
        return variants.stream().map(this::str).collect(Collectors.toList());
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

        List<Variant> popped = client.popQueueHead(key, hint, 3).get();
        assertEquals(List.of("q1", "q2", "q3"), toStrings(popped));

        Integer size = client.getSize(key).get();
        assertEquals(7, size);

        Variant head = client.peekHead(key).get();
        assertEquals("q4", str(head));
    }

    @Test
    @DisplayName("popQueueHead with count above size drains the queue")
    void testPopNMoreThanSizeDrains() throws ExecutionException, InterruptedException {
        String key = "queue_popn_drain_" + UUID.randomUUID();

        client.createQueue(key, items("d", 3)).get();

        List<Variant> popped = client.popQueueHead(key, 10).get();
        assertEquals(List.of("d1", "d2", "d3"), toStrings(popped));

        Integer size = client.getSize(key).get();
        assertEquals(0, size);
    }

    @Test
    @DisplayName("popQueueHead on an empty queue returns an empty list")
    void testPopFromEmptyQueue() throws ExecutionException, InterruptedException {
        String key = "queue_popn_empty_" + UUID.randomUUID();

        client.createQueue(key).get();

        List<Variant> popped = client.popQueueHead(key, 5).get();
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

        List<Variant> window = client.getQueueElementsInRange(key, hint, 1, 3, false).get();
        assertEquals(List.of("p2", "p3", "p4"), toStrings(window));

        Integer size = client.getSize(key).get();
        assertEquals(5, size);
    }

    // =========================================================================
    // 3. MID-RANGE, REVERSE AND DRAIN
    // =========================================================================

    @Test
    @DisplayName("mid-range pop removes exactly [start, end] from the head")
    void testMidRangePop() throws ExecutionException, InterruptedException {
        String key = "queue_midrange_" + UUID.randomUUID();

        KeyHintData hint = client.createQueue(key, items("m", 6)).get();
        assertNotNull(hint);

        List<Variant> popped = client.getAndDeleteQueueElementsInRange(key, hint, 2, 3, false).get();
        assertEquals(List.of("m3", "m4"), toStrings(popped));

        List<Variant> rest = client.getQueueElementsInRange(key, hint, 0, -1, false).get();
        assertEquals(List.of("m1", "m2", "m5", "m6"), toStrings(rest));
    }

    @Test
    @DisplayName("reverse pop returns the same head set in reversed order")
    void testReversePopOrder() throws ExecutionException, InterruptedException {
        String key = "queue_reverse_" + UUID.randomUUID();

        KeyHintData hint = client.createQueue(key, items("r", 4)).get();
        assertNotNull(hint);

        // reverse меняет только порядок выдачи: удаляется то же множество с головы
        List<Variant> popped = client.getAndDeleteQueueElementsInRange(key, hint, 0, 1, true).get();
        assertEquals(List.of("r2", "r1"), toStrings(popped));

        Integer size = client.getSize(key).get();
        assertEquals(2, size);
    }

    @Test
    @DisplayName("negative end drains the whole queue")
    void testDrainWithNegativeEnd() throws ExecutionException, InterruptedException {
        String key = "queue_drain_" + UUID.randomUUID();

        KeyHintData hint = client.createQueue(key, items("x", 4)).get();
        assertNotNull(hint);

        List<Variant> popped = client.getAndDeleteQueueElementsInRange(key, hint, 0, -1, false).get();
        assertEquals(List.of("x1", "x2", "x3", "x4"), toStrings(popped));

        Integer size = client.getSize(key).get();
        assertEquals(0, size);
    }

    // =========================================================================
    // 4. PUSH BATCH THEN POP BATCH
    // =========================================================================

    @Test
    @DisplayName("pushTail batch then popQueueHead batch")
    void testPushNPopN() throws ExecutionException, InterruptedException {
        String key = "queue_pushn_popn_" + UUID.randomUUID();

        KeyHintData hint = client.createQueue(key).get();
        assertNotNull(hint);

        Integer added = client.pushTail(key, hint, items("i", 5)).get();
        assertEquals(5, added);

        List<Variant> first = client.popQueueHead(key, hint, 2).get();
        assertEquals(List.of("i1", "i2"), toStrings(first));

        List<Variant> rest = client.getQueueElementsInRange(key, hint, 0, -1, false).get();
        assertEquals(List.of("i3", "i4", "i5"), toStrings(rest));
    }
}
