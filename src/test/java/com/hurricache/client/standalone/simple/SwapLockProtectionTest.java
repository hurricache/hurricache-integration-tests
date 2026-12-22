package com.hurricache.client.standalone.simple;

import com.hurricache.TestBase;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;
import com.hurricache.grpc.LockStatus;
import com.hurricache.grpc.LockType;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SwapLockProtectionTest extends TestBase {
    private static final int OWNER = 100;
    private static final int INTRUDER = 200;
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private String key(String prefix) {
        return prefix + "_" + UUID.randomUUID();
    }

    private KeyHintData samePartition(KeyHintData source) {
        return KeyHintData.of(null, source.getWeek_hash());
    }

    private CompletableFuture<MoveResult> swap(MoveEndpoint source, MoveEndpoint destination, int clientId) {
        return client.swap(source, destination, false, clientId, TIMEOUT);
    }

    @Test
    void readLockOnSourceRejectsEvenOwnerUntilUnlocked() throws Exception {
        String source = key("swap_lock_read_source");
        KeyHintData sourceHint = client.create(source, v("left")).get();
        String destination = key("swap_lock_read_destination");
        KeyHintData destinationHint = client.create(destination, samePartition(sourceHint), v("right")).get();
        assertEquals(LockStatus.OK,
                client.lock(source, sourceHint, LockType.READ_LOCK, OWNER, Duration.ofSeconds(30)).get());

        assertDenied(swap(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.scalar(bytes(destination), destinationHint), OWNER));
        assertDenied(swap(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.scalar(bytes(destination), destinationHint), INTRUDER));
        assertEquals("left", str(client.get(source, sourceHint, OWNER).get()));
        assertEquals("right", str(client.get(destination, destinationHint, OWNER).get()));

        assertEquals(LockStatus.OK, client.unlock(source, sourceHint, OWNER).get());
        MoveResult result = swap(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.scalar(bytes(destination), destinationHint), OWNER).get();
        assertTrue(result.isSuccess(), result.getMessage());
        assertEquals("right", str(client.get(source, sourceHint).get()));
        assertEquals("left", str(client.get(destination, destinationHint).get()));
    }

    @Test
    void writeAndGlobalSourceLocksAllowOwnerAndRejectIntruder() throws Exception {
        for (LockType lockType : List.of(LockType.WRITE_LOCK, LockType.GLOBAL)) {
            String source = key("swap_lock_source_" + lockType);
            KeyHintData sourceHint = client.createList(source, List.of(v("left"))).get();
            String destination = key("swap_lock_destination_" + lockType);
            KeyHintData destinationHint = client.createList(destination, samePartition(sourceHint), List.of(v("right"))).get();
            assertEquals(LockStatus.OK,
                    client.lock(source, sourceHint, lockType, OWNER, Duration.ofSeconds(30)).get());

            assertDenied(swap(MoveEndpoint.at(bytes(source), sourceHint, 0),
                    MoveEndpoint.at(bytes(destination), destinationHint, 0), INTRUDER));
            assertEquals("left", str(client.getList(source, sourceHint, OWNER).get().getFirst()));

            MoveResult result = swap(MoveEndpoint.at(bytes(source), sourceHint, 0),
                    MoveEndpoint.at(bytes(destination), destinationHint, 0), OWNER).get();
            assertTrue(result.isSuccess(), lockType + ": " + result.getMessage());
            assertEquals("right", str(client.getList(source, sourceHint, OWNER).get().getFirst()));
            assertEquals("left", str(client.getList(destination, destinationHint, OWNER).get().getFirst()));
            assertEquals(LockStatus.OK, client.unlock(source, sourceHint, OWNER).get());
        }
    }

    @Test
    void readLockOnDestinationRejectsSwapWithoutMutation() throws Exception {
        String source = key("swap_lock_destination_read_source");
        KeyHintData sourceHint = client.create(source, v("left")).get();
        String destination = key("swap_lock_destination_read_target");
        KeyHintData destinationHint = client.create(destination, samePartition(sourceHint), v("right")).get();
        assertEquals(LockStatus.OK, client.lock(destination, destinationHint,
                LockType.READ_LOCK, OWNER, Duration.ofSeconds(30)).get());

        assertDenied(swap(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.scalar(bytes(destination), destinationHint), OWNER));
        assertDenied(swap(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.scalar(bytes(destination), destinationHint), INTRUDER));
        assertEquals("left", str(client.get(source, sourceHint).get()));
        assertEquals("right", str(client.get(destination, destinationHint, OWNER).get()));

        assertEquals(LockStatus.OK, client.unlock(destination, destinationHint, OWNER).get());
        assertTrue(swap(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.scalar(bytes(destination), destinationHint), OWNER).get().isSuccess());
    }

    @Test
    void writeAndGlobalDestinationLocksAllowOwnerAndRejectIntruder() throws Exception {
        for (LockType lockType : List.of(LockType.WRITE_LOCK, LockType.GLOBAL)) {
            String source = key("swap_lock_destination_source_" + lockType);
            KeyHintData sourceHint = client.createList(source, List.of(v("left"))).get();
            String destination = key("swap_lock_destination_target_" + lockType);
            KeyHintData destinationHint = client.createList(destination, samePartition(sourceHint), List.of(v("right"))).get();
            assertEquals(LockStatus.OK, client.lock(destination, destinationHint,
                    lockType, OWNER, Duration.ofSeconds(30)).get());

            assertDenied(swap(MoveEndpoint.at(bytes(source), sourceHint, 0),
                    MoveEndpoint.at(bytes(destination), destinationHint, 0), INTRUDER));
            assertEquals("left", str(client.getList(source, sourceHint).get().getFirst()));
            assertEquals("right", str(client.getList(destination, destinationHint, OWNER).get().getFirst()));

            MoveResult result = swap(MoveEndpoint.at(bytes(source), sourceHint, 0),
                    MoveEndpoint.at(bytes(destination), destinationHint, 0), OWNER).get();
            assertTrue(result.isSuccess(), lockType + ": " + result.getMessage());
            assertEquals("right", str(client.getList(source, sourceHint).get().getFirst()));
            assertEquals("left", str(client.getList(destination, destinationHint, OWNER).get().getFirst()));
            assertEquals(LockStatus.OK, client.unlock(destination, destinationHint, OWNER).get());
        }
    }

    @Test
    void writeAndGlobalLocksOnBothSidesAllowSameOwner() throws Exception {
        for (LockType lockType : List.of(LockType.WRITE_LOCK, LockType.GLOBAL)) {
            String source = key("swap_lock_both_source_" + lockType);
            String destination = key("swap_lock_both_destination_" + lockType);
            KeyHintData sourceHint = client.createList(source, List.of(v("left"))).get();
            KeyHintData destinationHint = client.createList(destination, samePartition(sourceHint),
                    List.of(v("right"))).get();
            assertEquals(LockStatus.OK,
                    client.lock(source, sourceHint, lockType, OWNER, Duration.ofSeconds(30)).get());
            assertEquals(LockStatus.OK,
                    client.lock(destination, destinationHint, lockType, OWNER, Duration.ofSeconds(30)).get());

            assertDenied(swap(MoveEndpoint.at(bytes(source), sourceHint, 0),
                    MoveEndpoint.at(bytes(destination), destinationHint, 0), INTRUDER));
            assertEquals("left", str(client.getList(source, sourceHint, OWNER).get().getFirst()));
            assertEquals("right", str(client.getList(destination, destinationHint, OWNER).get().getFirst()));

            MoveResult result = swap(MoveEndpoint.at(bytes(source), sourceHint, 0),
                    MoveEndpoint.at(bytes(destination), destinationHint, 0), OWNER).get();
            assertTrue(result.isSuccess(), lockType + ": " + result.getMessage());
            assertEquals("right", str(client.getList(source, sourceHint, OWNER).get().getFirst()));
            assertEquals("left", str(client.getList(destination, destinationHint, OWNER).get().getFirst()));
            assertEquals(LockStatus.OK, client.unlock(source, sourceHint, OWNER).get());
            assertEquals(LockStatus.OK, client.unlock(destination, destinationHint, OWNER).get());
        }
    }
}
