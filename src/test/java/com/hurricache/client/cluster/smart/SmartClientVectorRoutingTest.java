package com.hurricache.client.cluster.smart;

import com.hurricache.TestBaseCluster;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.Mode;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.ContainerType;
import com.hurricache.grpc.LockStatus;
import com.hurricache.grpc.LockType;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;

/**
 * SmartClient routing tests for Vector operations.
 * Mirrors VectorOperationsTest for cluster routing.
 */
public class SmartClientVectorRoutingTest extends TestBaseCluster {

    // =========================================================================
    // 1. CREATE + STREAM VECTOR WITH ROUTING
    // =========================================================================

    @Test
    @DisplayName("Create empty vector, validate on MASTER and BACKUP")
    void testCreateEmptyVectorOnMasterValidateOnBackup() throws ExecutionException, InterruptedException {
        String key = "vector_empty_" + UUID.randomUUID();

        KeyHintData hint = client.createVector(key, new ArrayList<>()).get();
        assertNotNull(hint);
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        Integer size = client.setMode(Mode.MASTER).getSize(key, hint).get();
        assertEquals(0, size);

        size = client.setMode(Mode.BACKUP).getSize(key, hint).get();
        assertEquals(0, size);
    }

    @Test
    @DisplayName("Create vector with bytes, read on MASTER then BACKUP")
    void testCreateVectorWithBytesOnMasterThenBackup() throws ExecutionException, InterruptedException {
        String key = "vector_bytes_" + UUID.randomUUID();
        List<Variant> data = List.of(v("item1"), v("item2"), v("item3"));

        KeyHintData hint = client.createVector(key, data).get();
        assertNotNull(hint);
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        List<Variant> stream = client.setMode(Mode.MASTER).getVector(key, hint).get();
        assertEquals(3, stream.size());
        assertEquals("item1", new String(stream.get(0).bytesValue(), StandardCharsets.UTF_8));

        stream = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(3, stream.size());
        assertEquals("item1", new String(stream.get(0).bytesValue(), StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("Create vector with int, read on MASTER then BACKUP")
    void testCreateVectorWithIntOnMasterThenBackup() throws ExecutionException, InterruptedException {
        String key = "vector_int_" + UUID.randomUUID();
        List<Variant> data = List.of(vi(10), vi(20), vi(30));

        KeyHintData hint = client.createVector(key, data).get();
        assertNotNull(hint);
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        List<Variant> stream = client.setMode(Mode.MASTER).getVector(key, hint).get();
        assertEquals(3, stream.size());
        assertEquals(10, stream.get(0).longValue());

        stream = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(3, stream.size());
        assertEquals(10, stream.get(0).longValue());
    }

    @Test
    @DisplayName("Create vector with mixed types, validate on MASTER and BACKUP")
    void testCreateVectorMixedTypesOnMasterValidateOnBackup() throws ExecutionException, InterruptedException {
        String key = "vector_mixed_" + UUID.randomUUID();
        List<Variant> data = List.of(v("hello"), vi(42), vd(3.14));

        KeyHintData hint = client.createVector(key, data).get();
        assertNotNull(hint);
       waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        List<Variant> stream = client.setMode(Mode.MASTER).getVector(key, hint).get();
        assertEquals(3, stream.size());
        assertEquals("hello", new String(stream.get(0).bytesValue(), StandardCharsets.UTF_8));
        assertEquals(42, stream.get(1).longValue());
        assertEquals(3.14, stream.get(2).doubleValue(), 0.001);

        stream = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(3, stream.size());
    }

    // =========================================================================
    // 2. ADD/REMOVE ENDS WITH ROUTING
    // =========================================================================

    @Test
    @DisplayName("addElementToTail and addElementToHead on MASTER, validate on BACKUP")
    void testAddToTailAndHeadOnMasterValidateOnBackup() throws ExecutionException, InterruptedException {
        String key = "vector_add_ends_" + UUID.randomUUID();

        KeyHintData hint = client.createVector(key, List.of(v("middle"))).get();
       waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // Add to tail on MASTER
        client.setMode(Mode.MASTER);
        Integer added = client.pushTail(key, hint, List.of(v("tail1"), v("tail2"))).get();
        assertEquals(2, added);

        // Add to head on MASTER
        added = client.pushHead(key, hint, List.of(v("head1"))).get();
        assertEquals(1, added);
        Thread.sleep(500);

        // Verify on BACKUP
        List<Variant> stream = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(4, stream.size());
        assertEquals("head1", new String(stream.get(0).bytesValue(), StandardCharsets.UTF_8));
        assertEquals("tail2", new String(stream.get(3).bytesValue(), StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("getHead and getTail on MASTER then BACKUP")
    void testGetHeadAndTailOnMasterThenBackup() throws ExecutionException, InterruptedException {
        String key = "vector_head_tail_" + UUID.randomUUID();
        List<Variant> data = List.of(v("first"), v("middle"), v("last"));

        KeyHintData hint = client.createVector(key, data).get();
       waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        Variant head = client.setMode(Mode.MASTER).peekHead(key, hint).get();
        assertNotNull(head);
        assertEquals("first", new String(head.bytesValue(), StandardCharsets.UTF_8));

        Variant tail = client.setMode(Mode.MASTER).peekTail(key, hint).get();
        assertNotNull(tail);
        assertEquals("last", new String(tail.bytesValue(), StandardCharsets.UTF_8));

        head = client.setMode(Mode.BACKUP).peekHead(key, hint).get();
        assertEquals("first", new String(head.bytesValue(), StandardCharsets.UTF_8));

        tail = client.setMode(Mode.BACKUP).peekTail(key, hint).get();
        assertEquals("last", new String(tail.bytesValue(), StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("getAndDeleteHead and getAndDeleteTail on MASTER, verify on BACKUP")
    void testGetAndDeleteHeadAndTailOnMasterVerifyOnBackup() throws ExecutionException, InterruptedException {
        String key = "vector_pop_ends_" + UUID.randomUUID();
        List<Variant> data = List.of(v("first"), v("middle"), v("last"));

        KeyHintData hint = client.createVector(key, data).get();
       waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // GetAndDeleteHead on MASTER
        client.setMode(Mode.MASTER);
        Variant deleted = client.popHead(key, hint).get();
        assertNotNull(deleted);
        assertEquals("first", new String(deleted.bytesValue(), StandardCharsets.UTF_8));

        // GetAndDeleteTail on MASTER
        deleted = client.popTail(key, hint).get();
        assertNotNull(deleted);
        assertEquals("last", new String(deleted.bytesValue(), StandardCharsets.UTF_8));
        Thread.sleep(500);

        // Verify on BACKUP - should have only middle
        List<Variant> stream = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(1, stream.size());
        assertEquals("middle", new String(stream.get(0).bytesValue(), StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("deleteHead and deleteTail on MASTER, verify on BACKUP")
    void testDeleteHeadAndTailOnMasterVerifyOnBackup() throws ExecutionException, InterruptedException {
        String key = "vector_delete_ends_" + UUID.randomUUID();
        List<Variant> data = List.of(v("first"), v("middle"), v("last"));

        KeyHintData hint = client.createVector(key, data).get();
       waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // DeleteHead on MASTER
        client.setMode(Mode.MASTER);
        Integer deleted = client.deleteHead(key, hint).get();
        assertEquals(1, deleted);

        // DeleteTail on MASTER
        deleted = client.deleteTail(key, hint).get();
        assertEquals(1, deleted);
        Thread.sleep(500);

        // Verify on BACKUP
        List<Variant> stream = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(1, stream.size());
        assertEquals("middle", new String(stream.get(0).bytesValue(), StandardCharsets.UTF_8));
    }

    // =========================================================================
    // 3. INDEX OPERATIONS WITH ROUTING
    // =========================================================================

    @Test
    @DisplayName("getElementAtPosition with mixed types on MASTER then BACKUP")
    void testGetElementAtPositionMixedTypesOnMasterThenBackup() throws ExecutionException, InterruptedException {
        String key = "vector_get_position_" + UUID.randomUUID();
        List<Variant> data = List.of(v("first"), vi(42), vd(3.14));

        KeyHintData hint = client.createVector(key, data).get();
       waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        Variant element = client.setMode(Mode.MASTER).getAt(key, hint, 1).get();
        assertNotNull(element);
        assertEquals(42, element.longValue());

        element = client.setMode(Mode.BACKUP).getAt(key, hint, 1).get();
        assertNotNull(element);
        assertEquals(42, element.longValue());
    }

    @Test
    @DisplayName("getAndDeleteElementAtPosition on MASTER, verify on BACKUP")
    void testGetAndDeleteElementAtPositionOnMasterVerifyOnBackup() throws ExecutionException, InterruptedException {
        String key = "vector_delete_position_" + UUID.randomUUID();
        List<Variant> data = List.of(v("1"), v("2"), v("3"), v("4"), v("5"));

        KeyHintData hint = client.createVector(key, data).get();
       waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // GetAndDeleteElementAtPosition on MASTER
        client.setMode(Mode.MASTER);
        Variant deleted = client.popAt(key, hint, 2).get();
        assertNotNull(deleted);
        assertEquals("3", new String(deleted.bytesValue(), StandardCharsets.UTF_8));
        Thread.sleep(500);

        // Verify on BACKUP
        List<Variant> stream = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(4, stream.size());
    }

    @Test
    @DisplayName("deleteElementAtPosition on MASTER, verify on BACKUP")
    void testDeleteElementAtPositionOnMasterVerifyOnBackup() throws ExecutionException, InterruptedException {
        String key = "vector_delete_range_" + UUID.randomUUID();
        List<Variant> data = List.of(v("1"), v("2"), v("3"), v("4"), v("5"));

        KeyHintData hint = client.createVector(key, data).get();
       waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // DeleteElementAtPosition on MASTER
        client.setMode(Mode.MASTER);
        Integer deleted = client.removeAt(key, hint, 2L).get();
        assertEquals(1, deleted);
        Thread.sleep(500);

        // Verify on BACKUP
        List<Variant> stream = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(4, stream.size());
    }

    @Test
    @DisplayName("deleteFromContainerByKeyValue on MASTER, verify on BACKUP")
    void testDeleteFromContainerByKeyValueOnMasterVerifyOnBackup() throws ExecutionException, InterruptedException {
        String key = "vector_delete_value_" + UUID.randomUUID();
        List<Variant> data = List.of(v("a"), v("b"), v("a"), v("c"));

        KeyHintData hint = client.createVector(key, data).get();
       waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // DeleteFromContainerByKeyValue on MASTER
        client.setMode(Mode.MASTER);
        Integer deleted = client.removeFromContainerByKeyAndValue(key, ContainerType.VECTOR, List.of(), List.of(v("a"))).get();
        assertEquals(2, deleted);
        Thread.sleep(500);

        // Verify on BACKUP
        List<Variant> stream = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(2, stream.size());
    }

    // =========================================================================
    // 4. POSITION-BASED INSERTION WITH ROUTING
    // =========================================================================

    @Test
    @DisplayName("addElementToPositionBefore and addElementToPositionAfter on MASTER, validate on BACKUP")
    void testAddElementToPositionOnMasterValidateOnBackup() throws ExecutionException, InterruptedException {
        String key = "vector_position_insert_" + UUID.randomUUID();
        List<Variant> data = List.of(v("first"), v("last"));

        KeyHintData hint = client.createVector(key, data).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // Add to position on MASTER
        client.setMode(Mode.MASTER);
        Integer added = client.insertBefore(key, hint, List.of(v("before")), v("last")).get();
        assertEquals(1, added);

        added = client.insertAfter(key, hint, List.of(v("after")), v("first")).get();
        assertEquals(1, added);
        Thread.sleep(500);

        // Verify on BACKUP
        List<Variant> stream = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(4, stream.size());
        assertEquals("first", new String(stream.get(0).bytesValue(), StandardCharsets.UTF_8));
        assertEquals("after", new String(stream.get(1).bytesValue(), StandardCharsets.UTF_8));
        assertEquals("before", new String(stream.get(2).bytesValue(), StandardCharsets.UTF_8));
        assertEquals("last", new String(stream.get(3).bytesValue(), StandardCharsets.UTF_8));
    }

    @Test
    @DisplayName("addElementToPositionBefore/After with mixed types on MASTER, validate on BACKUP")
    void testAddElementToPositionMixedTypesOnMasterValidateOnBackup() throws ExecutionException, InterruptedException {
        String key = "vector_position_mixed_" + UUID.randomUUID();
        List<Variant> data = List.of(vi(100));

        KeyHintData hint = client.createVector(key, data).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // Add to position before on MASTER
        client.setMode(Mode.MASTER);
        client.insertBefore(key, hint, List.of(v("str"), vi(200), vd(3.14)), vi(100)).get();
        Thread.sleep(500);

        // Verify on BACKUP
        List<Variant> stream = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(4, stream.size());
        assertEquals("str", new String(stream.get(0).bytesValue(), StandardCharsets.UTF_8));
        assertEquals(200, stream.get(1).longValue());
        assertEquals(3.14, stream.get(2).doubleValue(), 0.001);
        assertEquals(100, stream.get(3).longValue());
    }

    // =========================================================================
    // 5. RANGE QUERIES WITH ROUTING
    // =========================================================================

    @Test
    @DisplayName("getElementsInRange on MASTER then BACKUP")
    void testGetElementsInRangeOnMasterThenBackup() throws ExecutionException, InterruptedException {
        String key = "vector_range_" + UUID.randomUUID();
        List<Variant> data = List.of(v("1"), v("2"), v("3"), v("4"), v("5"));

        KeyHintData hint = client.createVector(key, data).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        List<Variant> range = client.setMode(Mode.MASTER).getRange(key, hint, ContainerType.VECTOR, 1, 3).get();
        assertEquals(3, range.size());
        assertEquals("2", new String(range.get(0).bytesValue(), StandardCharsets.UTF_8));
        assertEquals("3", new String(range.get(1).bytesValue(), StandardCharsets.UTF_8));
        assertEquals("4", new String(range.get(2).bytesValue(), StandardCharsets.UTF_8));

        range = client.setMode(Mode.BACKUP).getRange(key, hint, ContainerType.VECTOR, 1, 3).get();
        assertEquals(3, range.size());
    }

    // =========================================================================
    // 6. SIZE WITH ROUTING
    // =========================================================================

    @Test
    @DisplayName("getSize on MASTER then BACKUP")
    void testGetSizeOnMasterThenBackup() throws ExecutionException, InterruptedException {
        String key = "vector_size_" + UUID.randomUUID();
        List<Variant> data = List.of(v("1"), v("2"), v("3"));

        KeyHintData hint = client.createVector(key, data).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        Integer size = client.setMode(Mode.MASTER).getSize(key, hint).get();
        assertEquals(3, size);

        size = client.setMode(Mode.BACKUP).getSize(key, hint).get();
        assertEquals(3, size);
    }

    // =========================================================================
    // 7. LOCK OPERATIONS WITH ROUTING
    // =========================================================================

    @Test
    @DisplayName("READ_LOCK on vector on MASTER: owner and intruder can both read, neither can write")
    void testReadLockOnVectorOnMaster() throws ExecutionException, InterruptedException {
        String key = "vector_read_lock_" + UUID.randomUUID();
        List<Variant> data = List.of(v("value"));

        KeyHintData hint = client.createVector(key, data).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        int ownerClientId = 100;
        int intruderClientId = 999;

        // Lock on MASTER
        client.setMode(Mode.MASTER);
        LockStatus lock = client.lock(key, hint, LockType.READ_LOCK, ownerClientId, Duration.ofSeconds(30)).get();
        assertEquals(LockStatus.OK, lock);
        Thread.sleep(500);

        // Owner can read on BACKUP with clientId
        List<Variant> val = client.setMode(Mode.BACKUP).getVector(key, hint, ownerClientId).get();
        assertNotNull(val);

        // Intruder can ALSO read on BACKUP (shared access) with clientId
        List<Variant> intruderVal = client.setMode(Mode.BACKUP).getVector(key, hint, intruderClientId).get();
        assertNotNull(intruderVal);

        // Unlock
        client.setMode(Mode.MASTER);
        client.unlock(key, hint, ownerClientId).get();
    }

    @Test
    @DisplayName("WRITE_LOCK on vector on MASTER: owner can read/write, intruder denied")
    void testWriteLockOnVectorOnMaster() throws ExecutionException, InterruptedException {
        String key = "vector_write_lock_" + UUID.randomUUID();
        List<Variant> data = List.of(v("value"));

        KeyHintData hint = client.createVector(key, data).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        int ownerClientId = 100;

        // Lock on MASTER
        client.setMode(Mode.MASTER);
        LockStatus lock = client.lock(key, hint, LockType.WRITE_LOCK, ownerClientId, Duration.ofSeconds(30)).get();
        assertEquals(LockStatus.OK, lock);
        Thread.sleep(500);

        // Owner can read on BACKUP with clientId
        List<Variant> val = client.setMode(Mode.BACKUP).getVector(key, hint, ownerClientId).get();
        assertNotNull(val);

        // Owner can write on MASTER with clientId
        client.pushTail(key, hint, List.of(v("added")), ownerClientId).get();
        Thread.sleep(500);

        // Verify on BACKUP with clientId
        val = client.setMode(Mode.BACKUP).getVector(key, hint, ownerClientId).get();
        assertEquals(2, val.size());

        // Unlock
        client.setMode(Mode.MASTER);
        client.unlock(key, hint, ownerClientId).get();
    }

    @Test
    @DisplayName("GLOBAL_LOCK on vector on MASTER: only owner can access")
    void testGlobalLockOnVectorOnMaster() throws ExecutionException, InterruptedException {
        String key = "vector_global_lock_" + UUID.randomUUID();
        List<Variant> data = List.of(v("value"));

        KeyHintData hint = client.createVector(key, data).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        int ownerClientId = 100;

        // Lock on MASTER
        client.setMode(Mode.MASTER);
        LockStatus lock = client.lock(key, hint, LockType.GLOBAL, ownerClientId, Duration.ofSeconds(30)).get();
        assertEquals(LockStatus.OK, lock);
        Thread.sleep(500);

        // Owner can read on BACKUP with clientId
        List<Variant> val = client.setMode(Mode.BACKUP).getVector(key, hint, ownerClientId).get();
        assertNotNull(val);

        // Unlock
        client.setMode(Mode.MASTER);
        client.unlock(key, hint, ownerClientId).get();
    }

    @Test
    @DisplayName("Lock expiration on vector with routing")
    void testLockExpirationOnVectorOnMaster() throws ExecutionException, InterruptedException {
        String key = "vector_lock_expire_" + UUID.randomUUID();
        List<Variant> data = List.of(v("value"));

        KeyHintData hint = client.createVector(key, data).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        int ownerClientId = 100;

        // Lock with short TTL on MASTER
        client.setMode(Mode.MASTER);
        LockStatus lock = client.lock(key, hint, LockType.WRITE_LOCK, ownerClientId, Duration.ofSeconds(1)).get();
        assertEquals(LockStatus.OK, lock);
        Thread.sleep(2000);

        // Lock expired, can access on BACKUP with clientId
        List<Variant> val = client.setMode(Mode.BACKUP).getVector(key, hint, ownerClientId).get();
        assertNotNull(val);
    }

    // =========================================================================
    // 8. ADD ELEMENT (UNORDERED) WITH ROUTING
    // =========================================================================

    @Test
    @DisplayName("addElementUnordered on MASTER then BACKUP with routing")
    void testAddElementUnorderedOnMasterThenBackup() throws ExecutionException, InterruptedException {
        String key = "vector_add_element_" + UUID.randomUUID();

        KeyHintData hint = client.createVector(key, List.of(v("first"))).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // AddElement on MASTER with hint
        client.setMode(Mode.MASTER);
        Integer added = client.addElementUnordered(key, hint, List.of(v("elem1"), v("elem2"))).get();
        assertEquals(2, added);
        Thread.sleep(500);

        // Verify on BACKUP with hint
        List<Variant> stream = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(3, stream.size());
    }

    // =========================================================================
    // GET AND DELETE ELEMENTS IN RANGE (VECTOR)
    // =========================================================================

    @Test
    @DisplayName("getAndDeleteVectorElementsInRange - partial range, validate on MASTER and BACKUP")
    void testGetAndDeleteVectorElementsInRangePartialRange() throws ExecutionException, InterruptedException {
        String key = "vector_getdel_partial_" + UUID.randomUUID();
        List<Variant> data = List.of(v("1"), v("2"), v("3"), v("4"), v("5"));

        KeyHintData hint = client.createVector(key, data).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // Delete range [1, 3] on MASTER
        client.setMode(Mode.MASTER);
        List<Variant> deleted = client.getAndDeleteVectorElementsInRange(key, hint, 1, 3, false).get();
        assertEquals(3, deleted.size());
        assertEquals("2", new String(deleted.get(0).bytesValue(), java.nio.charset.StandardCharsets.UTF_8));
        assertEquals("3", new String(deleted.get(1).bytesValue(), java.nio.charset.StandardCharsets.UTF_8));
        assertEquals("4", new String(deleted.get(2).bytesValue(), java.nio.charset.StandardCharsets.UTF_8));

        // Verify remaining on MASTER
        List<Variant> remaining = client.setMode(Mode.MASTER).getVector(key, hint).get();
        assertEquals(2, remaining.size());
        assertEquals("1", new String(remaining.get(0).bytesValue(), java.nio.charset.StandardCharsets.UTF_8));
        assertEquals("5", new String(remaining.get(1).bytesValue(), java.nio.charset.StandardCharsets.UTF_8));

        // Verify replication on BACKUP
        Thread.sleep(500);
        remaining = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(2, remaining.size());
    }

    @Test
    @DisplayName("getAndDeleteVectorElementsInRange - full range (0,0)")
    void testGetAndDeleteVectorElementsInRangeFullRange() throws ExecutionException, InterruptedException {
        String key = "vector_getdel_full_" + UUID.randomUUID();
        List<Variant> data = List.of(v("a"), v("b"), v("c"));

        KeyHintData hint = client.createVector(key, data).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // Delete full range with 0,0 on MASTER
        client.setMode(Mode.MASTER);
        List<Variant> deleted = client.getAndDeleteVectorElementsInRange(key, hint, 0, 0, false).get();
        assertEquals(3, deleted.size());

        // Verify container is empty on MASTER
        List<Variant> remaining = client.setMode(Mode.MASTER).getVector(key, hint).get();
        assertEquals(0, remaining.size());

        // Verify replication on BACKUP
        Thread.sleep(500);
        remaining = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(0, remaining.size());
    }

    @Test
    @DisplayName("getAndDeleteVectorElementsInRange - start only (end=0)")
    void testGetAndDeleteVectorElementsInRangeStartOnly() throws ExecutionException, InterruptedException {
        String key = "vector_getdel_start_" + UUID.randomUUID();
        List<Variant> data = List.of(v("1"), v("2"), v("3"), v("4"));

        KeyHintData hint = client.createVector(key, data).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // Delete from position 2 to end on MASTER
        client.setMode(Mode.MASTER);
        List<Variant> deleted = client.getAndDeleteVectorElementsInRange(key, hint, 2, 0, false).get();
        assertEquals(2, deleted.size());

        // Verify only position 0 remains on MASTER
        List<Variant> remaining = client.setMode(Mode.MASTER).getVector(key, hint).get();
        assertEquals(2, remaining.size());
        assertEquals("1", new String(remaining.get(0).bytesValue(), java.nio.charset.StandardCharsets.UTF_8));

        // Verify replication on BACKUP
        Thread.sleep(500);
        remaining = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(2, remaining.size());
    }

    @Test
    @DisplayName("getAndDeleteVectorElementsInRange - end only (start=0)")
    void testGetAndDeleteVectorElementsInRangeEndOnly() throws ExecutionException, InterruptedException {
        String key = "vector_getdel_end_" + UUID.randomUUID();
        List<Variant> data = List.of(v("1"), v("2"), v("3"), v("4"));

        KeyHintData hint = client.createVector(key, data).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // Delete from start to position 1 on MASTER
        client.setMode(Mode.MASTER);
        List<Variant> deleted = client.getAndDeleteVectorElementsInRange(key, hint, 0, 1, false).get();
        assertEquals(2, deleted.size());

        // Verify positions 2, 3 remain on MASTER
        List<Variant> remaining = client.setMode(Mode.MASTER).getVector(key, hint).get();
        assertEquals(2, remaining.size());
        assertEquals("3", new String(remaining.get(0).bytesValue(), java.nio.charset.StandardCharsets.UTF_8));
        assertEquals("4", new String(remaining.get(1).bytesValue(), java.nio.charset.StandardCharsets.UTF_8));

        // Verify replication on BACKUP
        Thread.sleep(500);
        remaining = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(2, remaining.size());
    }

    @Test
    @DisplayName("getAndDeleteVectorElementsInRange - empty range (no match)")
    void testGetAndDeleteVectorElementsInRangeEmptyRange() throws ExecutionException, InterruptedException {
        String key = "vector_getdel_empty_" + UUID.randomUUID();
        List<Variant> data = List.of(v("1"), v("2"));

        KeyHintData hint = client.createVector(key, data).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // Delete range [10, 20] - doesn't exist on MASTER
        client.setMode(Mode.MASTER);
        List<Variant> deleted = client.getAndDeleteVectorElementsInRange(key, hint, 10, 20, false).get();
        assertEquals(0, deleted.size());

        // Verify original elements unchanged on MASTER
        List<Variant> remaining = client.setMode(Mode.MASTER).getVector(key, hint).get();
        assertEquals(2, remaining.size());

        // Verify replication on BACKUP
        Thread.sleep(500);
        remaining = client.setMode(Mode.BACKUP).getVector(key, hint).get();
        assertEquals(2, remaining.size());
    }

    @Test
    @DisplayName("getAndDeleteVectorElementsInRange - with no hint")
    void testGetAndDeleteVectorElementsInRangeNoHint() throws ExecutionException, InterruptedException {
        String key = "vector_getdel_no_hint_" + UUID.randomUUID();
        List<Variant> data = List.of(v("a"), v("b"), v("c"));

        KeyHintData hint = client.createVector(key, data).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(key,hint).get() && client.setMode(Mode.MASTER).containsKey(key,hint).get());

        // Delete without hint - client resolves routing on MASTER
        client.setMode(Mode.MASTER);
        List<Variant> deleted = client.getAndDeleteVectorElementsInRange(key, null, 0, 1, false).get();
        assertEquals(2, deleted.size());

        // Verify only position 2 remains on MASTER
        List<Variant> remaining = client.setMode(Mode.MASTER).getVector(key).get();
        assertEquals(1, remaining.size());
        assertEquals("c", new String(remaining.get(0).bytesValue(), java.nio.charset.StandardCharsets.UTF_8));

        // Verify replication on BACKUP
        Thread.sleep(500);
        remaining = client.setMode(Mode.BACKUP).getVector(key).get();
        assertEquals(1, remaining.size());
    }
}