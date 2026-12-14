package com.hurricache.lifecycle;

import com.hurricache.client.intf.HurriCacheClientInterface;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.OrderedPayload;
import com.hurricache.client.intf.OrderedVariant;
import com.hurricache.client.intf.Payload;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.ContainerType;
import com.hurricache.grpc.LockStatus;
import com.hurricache.grpc.LockType;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Memory-lifecycle test for valgrind/ASan runs: creates, mutates and deletes
 * 100 scalars and 100 containers of every type, plus TTL expiration paths.
 * Every container operation of the client API is exercised.
 *
 * Для валгринда: в конце можно дождаться полного цикла defer-очистки
 * (-Dhurricache.test.cleanupWaitMs=900000).
 */
@org.junit.jupiter.api.TestMethodOrder(org.junit.jupiter.api.MethodOrderer.OrderAnnotation.class)
public abstract class LifecycleTestBase {

    protected static final int N = 100;
    protected static final Duration TIMEOUT = Duration.ofSeconds(30);
    protected static final Duration TTL_10S = Duration.ofSeconds(10);

    protected abstract HurriCacheClientInterface getClient();

    private HurriCacheClientInterface client;
    private final String runId = java.util.UUID.randomUUID().toString().substring(0, 8);

    protected HurriCacheClientInterface c() {
        if (client == null) client = getClient();
        return client;
    }

    protected void closeClient() {
        if (client != null) client.shutdown();
        client = null;
    }

    protected byte[] key(String prefix, int i) {
        return (prefix + ":" + runId + ":" + i).getBytes(StandardCharsets.UTF_8);
    }

    // На кластере после create ждём видимости на мастере и бэкапе (репликация async).
    protected void awaitKey(byte[] k, KeyHintData hint) {
    }

    // На кластере после remove ждём исчезновения на мастере и бэкапе.
    protected void awaitAbsent(byte[] k, KeyHintData hint) {
    }

    protected Variant v(int i) {
        return Variant.ofBytes(("val-" + i).getBytes(StandardCharsets.UTF_8));
    }

    protected <T> T op(String name, java.util.concurrent.CompletableFuture<T> f) throws Exception {
        try {
            return f.get();
        } catch (java.util.concurrent.ExecutionException e) {
            System.err.println("OP FAILED: " + name);
            throw e;
        }
    }

    protected OrderedVariant ov(int i) {
        return OrderedVariant.of(v(i), (long) i);
    }

    protected OrderedPayload op(int i) {
        return OrderedPayload.of((long) i, ("mk-" + i).getBytes(StandardCharsets.UTF_8));
    }

    protected List<Variant> vs(int from, int count) {
        List<Variant> out = new ArrayList<>(count);
        for (int i = from; i < from + count; i++) out.add(v(i));
        return out;
    }

    protected List<OrderedVariant> ovs(int from, int count) {
        List<OrderedVariant> out = new ArrayList<>(count);
        for (int i = from; i < from + count; i++) out.add(ov(i));
        return out;
    }

    protected List<Payload> ps(int from, int count) {
        List<Payload> out = new ArrayList<>(count);
        for (int i = from; i < from + count; i++) out.add(op(i));
        return out;
    }

    // =====================================================================
    // Scalars: create/update/delete + atomics + locks + TTL
    // =====================================================================

    @Test
    void scalarLifecycle() throws Exception {
        for (int i = 0; i < N; i++) {
            byte[] k = key("lc:scalar", i);
            Variant initial = switch (i % 3) {
                case 0 -> v(i);
                case 1 -> Variant.ofLong(i);
                default -> Variant.ofDouble(i + 0.5);
            };
            KeyHintData hint = c().create(k, null, initial, null, 0, TIMEOUT).get();
            awaitKey(k, hint);

            Variant got = c().get(k, hint, 0, TIMEOUT).get();
            assertFalse(got.isNone());
            assertTrue(c().containsKey(k, hint, 0, TIMEOUT).get());

            Variant replacement = switch (i % 3) {
                case 0 -> v(i + 1000);
                case 1 -> Variant.ofLong(i + 1000);
                default -> Variant.ofDouble(i + 1000.5);
            };
            op("replace:" + i, c().replace(k, hint, replacement, null, 0, TIMEOUT));
            Variant afterReplace = c().get(k, hint, 0, TIMEOUT).get();
            switch (i % 3) {
                case 0 -> assertArrayEquals(v(i + 1000).bytesValue(), afterReplace.bytesValue());
                case 1 -> assertEquals(i + 1000L, afterReplace.longValue());
                default -> assertEquals(i + 1000.5, afterReplace.doubleValue());
            }

            if (i % 3 == 1) {
                op("add:" + i, c().add(k, hint, 5L, null, 0, TIMEOUT));
                op("sub:" + i, c().sub(k, hint, 2L, null, 0, TIMEOUT));
                op("and:" + i, c().and(k, hint, 0xFFL, null, 0, TIMEOUT));
                op("or:" + i, c().or(k, hint, 0x100L, null, 0, TIMEOUT));
                op("xor:" + i, c().xor(k, hint, 0x0FL, null, 0, TIMEOUT));
                op("exchange:" + i, c().exchange(k, hint, 42L, null, 0, TIMEOUT));
                op("cas:" + i, c().compareAndSet(k, hint, 42L, 43L, null, 0, TIMEOUT));
            } else if (i % 3 == 2) {
                op("addD:" + i, c().add(k, hint, 1.5, null, 0, TIMEOUT));
                op("exchangeD:" + i, c().exchange(k, hint, 3.5, null, 0, TIMEOUT));
            }

            if (i % 10 == 0) {
                assertEquals(LockStatus.OK, c().lock(k, hint, LockType.WRITE_LOCK, 0, Duration.ofSeconds(5), TIMEOUT).get());
                assertEquals(LockStatus.OK, c().unlock(k, hint, 0, TIMEOUT).get());
            }

            if (i % 7 == 0) {
                c().pop(k, hint, 0, TIMEOUT).get();
            } else {
                c().remove(k, hint, 0, TIMEOUT).get();
            }
            awaitAbsent(k, hint);
        }
    }

    // =====================================================================
    // TTL: scalars + all container types expire through the defer path
    // =====================================================================

    @Test
    void ttlLifecycle() throws Exception {
        for (int i = 0; i < N; i++) {
            byte[] k = key("lc:ttl:scalar", i);
            c().create(k, null, v(i), TTL_10S, 0, TIMEOUT).get();
            assertTrue(c().containsKey(k, null, 0, TIMEOUT).get(), "key not created: " + new String(k));
            if (i % 10 == 0) {
                long ttl = c().getTtl(k, null, 0, TIMEOUT).get();
                assertTrue(ttl > 0 && ttl <= 10_000, "ttl=" + ttl);
                // продлеваем, пока ключ жив — setTtl/getTtl
                c().setTtl(k, null, 20_000, 0, TIMEOUT).get();
            }
        }
        for (int i = 0; i < N; i++) {
            c().createVector(key("lc:ttl:vector", i), null, vs(0, 3), TTL_10S, 0, TIMEOUT).get();
            c().createList(key("lc:ttl:list", i), null, vs(0, 3), TTL_10S, 0, TIMEOUT).get();
            c().createQueue(key("lc:ttl:queue", i), null, vs(0, 3), TTL_10S, 0, TIMEOUT).get();
            c().createSet(key("lc:ttl:set", i), null, vs(0, 3), TTL_10S, 0, TIMEOUT).get();
            c().createMap(key("lc:ttl:map", i), null, Map.of(op(i), v(i)), TTL_10S, 0, TIMEOUT).get();
            c().createOrderedSet(key("lc:ttl:oset", i), null, ovs(0, 3), TTL_10S, 0, TIMEOUT).get();
            c().createOrderedMap(key("lc:ttl:omap", i), null, Map.of(op(i), v(i)), TTL_10S, 0, TIMEOUT).get();
        }
    }

    // =====================================================================
    // VECTOR
    // =====================================================================

    @Test
    void vectorLifecycle() throws Exception {
        for (int i = 0; i < N; i++) {
            byte[] k = key("lc:vector", i);
            KeyHintData hint = c().createVector(k, null, vs(0, 3), null, 0, TIMEOUT).get();
            awaitKey(k, hint);
            assertEquals(3, c().getSize(k, hint, 0, TIMEOUT).get());

            c().getAt(k, hint, 0, 0, TIMEOUT).get();
            c().insertAt(k, hint, vs(3, 1), 1, 0, TIMEOUT).get();
            c().pushTail(k, hint, vs(4, 1), 0, TIMEOUT).get();
            c().pushHead(k, hint, vs(5, 1), 0, TIMEOUT).get();
            c().getRange(k, hint, ContainerType.VECTOR, 0, 2, 0, TIMEOUT).get();
            c().popTail(k, hint, 0, TIMEOUT).get();
            c().popHead(k, hint, 0, TIMEOUT).get();
            c().removeAt(k, hint, 0, 0, 0, TIMEOUT).get();
            c().getVector(k, hint, 0, TIMEOUT).get();
            c().remove(k, hint, 0, TIMEOUT).get();
            awaitAbsent(k, hint);
        }
    }

    // =====================================================================
    // LIST
    // =====================================================================

    @Test
    void listLifecycle() throws Exception {
        for (int i = 0; i < N; i++) {
            byte[] k = key("lc:list", i);
            KeyHintData hint = c().createList(k, null, vs(0, 3), null, 0, TIMEOUT).get();
            awaitKey(k, hint);

            c().pushTail(k, hint, vs(3, 1), 0, TIMEOUT).get();
            c().pushHead(k, hint, vs(4, 1), 0, TIMEOUT).get();
            c().insertBefore(k, hint, vs(5, 1), v(0), 0, TIMEOUT).get();
            c().insertAfter(k, hint, vs(6, 1), v(0), 0, TIMEOUT).get();
            c().popHead(k, hint, 0, TIMEOUT).get();
            c().popTail(k, hint, 0, TIMEOUT).get();
            c().getRange(k, hint, ContainerType.LIST, 0, 1, 0, TIMEOUT).get();
            c().removeAt(k, hint, 0, 0, 0, TIMEOUT).get();
            c().getList(k, hint, 0, TIMEOUT).get();
            c().remove(k, hint, 0, TIMEOUT).get();
            awaitAbsent(k, hint);
        }
    }

    // =====================================================================
    // QUEUE
    // =====================================================================

    @Test
    void queueLifecycle() throws Exception {
        for (int i = 0; i < N; i++) {
            byte[] k = key("lc:queue", i);
            KeyHintData hint = c().createQueue(k, null, vs(0, 3), null, 0, TIMEOUT).get();
            awaitKey(k, hint);

            c().pushTail(k, hint, vs(3, 1), 0, TIMEOUT).get();
            c().peekHead(k, hint, 0, TIMEOUT).get();
            c().peekTail(k, hint, 0, TIMEOUT).get();
            c().getQueueElementsInRange(k, hint, 0, 1, false, 0, TIMEOUT).get();
            c().getAndDeleteQueueElementsInRange(k, hint, 0, 0, false, 0, TIMEOUT).get();
            c().popHead(k, hint, 0, TIMEOUT).get();
            c().getSize(k, hint, 0, TIMEOUT).get();
            c().remove(k, hint, 0, TIMEOUT).get();
            awaitAbsent(k, hint);
        }
    }

    // =====================================================================
    // SET
    // =====================================================================

    @Test
    void setLifecycle() throws Exception {
        for (int i = 0; i < N; i++) {
            byte[] k = key("lc:set", i);
            KeyHintData hint = c().createSet(k, null, vs(0, 3), null, 0, TIMEOUT).get();
            awaitKey(k, hint);

            c().addElementUnordered(k, hint, vs(3, 2), 0, TIMEOUT).get();
            c().containsKey(k, hint, v(3).bytesValue(), 0, TIMEOUT).get();
            c().getSet(k, hint, 0, TIMEOUT).get();
            c().removeFromContainerByKeyAndValue(k, hint, List.of(), vs(3, 1), 0, TIMEOUT).get();
            c().getSize(k, hint, 0, TIMEOUT).get();
            c().remove(k, hint, 0, TIMEOUT).get();
            awaitAbsent(k, hint);
        }
    }

    // =====================================================================
    // MAP
    // =====================================================================

    @Test
    void mapLifecycle() throws Exception {
        for (int i = 0; i < N; i++) {
            byte[] k = key("lc:map", i);
            KeyHintData hint = c().createMap(k, null, Map.of(op(i), v(i)), null, 0, TIMEOUT).get();
            awaitKey(k, hint);

            c().putAll(k, hint, ps(i + 1, 1), vs(i + 100, 1), 0, TIMEOUT).get();
            c().getInContainer(k, hint, op(i).getValue(), 0, TIMEOUT).get();
            c().update(k, hint, op(i).getValue(), v(i + 200), 0, TIMEOUT).get();
            c().containsKey(k, hint, op(i).getValue(), 0, TIMEOUT).get();
            c().popInContainer(k, hint, op(i + 1).getValue(), 0, TIMEOUT).get();
            c().removeFromContainerByKey(k, hint, op(i), 0, TIMEOUT).get();
            c().getMap(k, hint, 0, TIMEOUT).get();
            c().remove(k, hint, 0, TIMEOUT).get();
            awaitAbsent(k, hint);
        }
    }

    // =====================================================================
    // ORDERED_SET
    // =====================================================================

    @Test
    void orderedSetLifecycle() throws Exception {
        for (int i = 0; i < N; i++) {
            byte[] k = key("lc:oset", i);
            KeyHintData hint = c().createOrderedSet(k, null, ovs(0, 3), null, 0, TIMEOUT).get();
            awaitKey(k, hint);

            c().addElementWithWeight(k, hint, ovs(3, 2), 0, TIMEOUT).get();
            c().getOrderedSet(k, hint, 0, TIMEOUT).get();
            c().getElementInRangeOrderedSet(k, hint, 0, 100, false, 0, TIMEOUT).get();
            c().getAndDeleteElementInRangeOrderedSet(k, hint, 0, 0, false, 0, TIMEOUT).get();
            c().getSize(k, hint, 0, TIMEOUT).get();
            c().remove(k, hint, 0, TIMEOUT).get();
            awaitAbsent(k, hint);
        }
    }

    // =====================================================================
    // ORDERED_MAP
    // =====================================================================

    @Test
    void orderedMapLifecycle() throws Exception {
        for (int i = 0; i < N; i++) {
            byte[] k = key("lc:omap", i);
            KeyHintData hint = c().createOrderedMap(k, null, Map.of(op(i), v(i)), null, 0, TIMEOUT).get();
            awaitKey(k, hint);

            c().addElementOrderedMap(k, hint, List.of(op(i + 1)), vs(i + 100, 1), 0, TIMEOUT).get();
            c().getOrderedMap(k, hint, 0, TIMEOUT).get();
            c().getElementInRangeOrderedMap(k, hint, 0, 1000, false, 0, TIMEOUT).get();
            c().update(k, hint, op(i), (long) (i + 500), 0, TIMEOUT).get();
            c().getAndDeleteElementInRangeOrderedMap(k, hint, 0, 0, false, 0, TIMEOUT).get();
            c().getSize(k, hint, 0, TIMEOUT).get();
            c().remove(k, hint, 0, TIMEOUT).get();
            awaitAbsent(k, hint);
        }
    }
}
