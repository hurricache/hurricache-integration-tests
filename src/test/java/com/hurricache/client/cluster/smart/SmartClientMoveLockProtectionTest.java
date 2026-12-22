package com.hurricache.client.cluster.smart;

import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.Mode;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;
import com.hurricache.grpc.LockStatus;
import com.hurricache.grpc.LockType;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SmartClientMoveLockProtectionTest extends ClusterMoveTestSupport {
    private static final int OWNER = 100;
    private static final int INTRUDER = 200;

    @Test
    void readLockOnSourceRejectsEvenOwnerUntilUnlocked() throws Exception {
        String source = key("move_cluster_lock_read_source");
        String destination = key("move_cluster_lock_read_destination");
        KeyHintData sourceHint = client.setMode(Mode.MASTER).create(source, v("value")).get();
        awaitReplicated(source, sourceHint);
        assertEquals(LockStatus.OK, client.setMode(Mode.MASTER)
                .lock(source, sourceHint, LockType.READ_LOCK, OWNER, Duration.ofSeconds(30)).get());

        assertDenied(move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.scalar(bytes(destination), samePartition(sourceHint)), false, OWNER));
        assertDenied(move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.scalar(bytes(destination), samePartition(sourceHint)), false, INTRUDER));

        assertEquals("value", str(client.setMode(Mode.MASTER).get(source, sourceHint, OWNER).get()));
        assertFalse(client.setMode(Mode.MASTER).containsKey(destination, samePartition(sourceHint)).get());
        assertEquals(LockStatus.OK, client.setMode(Mode.MASTER).unlock(source, sourceHint, OWNER).get());
        MoveResult moved = move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.scalar(bytes(destination), samePartition(sourceHint)), false, OWNER).get();
        assertTrue(moved.isSuccess(), moved.getMessage());
        assertEquals("value", str(client.setMode(Mode.MASTER).get(destination, moved.getHint()).get()));
        waitForCondition(() -> "value".equals(str(client.setMode(Mode.BACKUP)
                        .get(destination, moved.getHint()).get())),
                REPLICATION_TIMEOUT, Duration.ofMillis(20));
    }

    @Test
    void writeAndGlobalSourceLocksAllowOwnerAndRejectIntruder() throws Exception {
        for (LockType lockType : List.of(LockType.WRITE_LOCK, LockType.GLOBAL)) {
            String source = key("move_cluster_lock_source_" + lockType);
            String destination = key("move_cluster_lock_destination_" + lockType);
            KeyHintData sourceHint = client.setMode(Mode.MASTER)
                    .createList(source, List.of(v("value"))).get();
            awaitReplicated(source, sourceHint);
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER)
                    .lock(source, sourceHint, lockType, OWNER, Duration.ofSeconds(30)).get());

            assertDenied(move(MoveEndpoint.at(bytes(source), sourceHint, 0),
                    MoveEndpoint.scalar(bytes(destination), samePartition(sourceHint)), false, INTRUDER));
            assertEquals(1, client.setMode(Mode.MASTER).getSize(source, sourceHint, OWNER).get());
            assertFalse(client.setMode(Mode.MASTER).containsKey(destination, samePartition(sourceHint)).get());

            MoveResult moved = move(MoveEndpoint.at(bytes(source), sourceHint, 0),
                    MoveEndpoint.scalar(bytes(destination), samePartition(sourceHint)), false, OWNER).get();
            assertTrue(moved.isSuccess(), lockType + ": " + moved.getMessage());
            assertEquals(0, client.setMode(Mode.MASTER).getSize(source, sourceHint, OWNER).get());
            assertEquals("value", str(client.setMode(Mode.MASTER).get(destination, moved.getHint()).get()));
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER).unlock(source, sourceHint, OWNER).get());
            waitForCondition(() -> client.setMode(Mode.BACKUP).getSize(source, sourceHint).get() == 0
                            && "value".equals(str(client.setMode(Mode.BACKUP)
                            .get(destination, moved.getHint()).get())),
                    REPLICATION_TIMEOUT, Duration.ofMillis(20));
        }
    }

    @Test
    void readLockOnDestinationRejectsMoveWithoutConsumingSource() throws Exception {
        String source = key("move_cluster_lock_destination_read_source");
        String destination = key("move_cluster_lock_destination_read_target");
        KeyHintData sourceHint = client.setMode(Mode.MASTER).create(source, v("value")).get();
        KeyHintData destinationHint = client.setMode(Mode.MASTER)
                .createList(destination, samePartition(sourceHint), List.of()).get();
        awaitReplicated(source, sourceHint);
        awaitReplicated(destination, destinationHint);
        assertEquals(LockStatus.OK, client.setMode(Mode.MASTER)
                .lock(destination, destinationHint, LockType.READ_LOCK, OWNER, Duration.ofSeconds(30)).get());

        assertDenied(move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.at(bytes(destination), destinationHint, 0), false, OWNER));
        assertDenied(move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.at(bytes(destination), destinationHint, 0), false, INTRUDER));

        assertEquals("value", str(client.setMode(Mode.MASTER).get(source, sourceHint).get()));
        assertEquals(0, client.setMode(Mode.MASTER).getSize(destination, destinationHint, OWNER).get());
        assertEquals(LockStatus.OK, client.setMode(Mode.MASTER).unlock(destination, destinationHint, OWNER).get());
        MoveResult moved = move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.at(bytes(destination), destinationHint, 0), false, OWNER).get();
        assertTrue(moved.isSuccess(), moved.getMessage());
        assertEquals(List.of("value"), client.setMode(Mode.MASTER)
                .getList(destination, destinationHint).get().stream().map(this::str).toList());
        waitForCondition(() -> client.setMode(Mode.BACKUP).getSize(destination, destinationHint).get() == 1,
                REPLICATION_TIMEOUT, Duration.ofMillis(20));
    }

    @Test
    void writeAndGlobalDestinationLocksAllowOwnerAndRejectIntruder() throws Exception {
        for (LockType lockType : List.of(LockType.WRITE_LOCK, LockType.GLOBAL)) {
            String source = key("move_cluster_lock_destination_source_" + lockType);
            String destination = key("move_cluster_lock_destination_target_" + lockType);
            KeyHintData sourceHint = client.setMode(Mode.MASTER).create(source, v("value")).get();
            KeyHintData destinationHint = client.setMode(Mode.MASTER)
                    .createList(destination, samePartition(sourceHint), List.of()).get();
            awaitReplicated(source, sourceHint);
            awaitReplicated(destination, destinationHint);
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER)
                    .lock(destination, destinationHint, lockType, OWNER, Duration.ofSeconds(30)).get());

            assertDenied(move(MoveEndpoint.scalar(bytes(source), sourceHint),
                    MoveEndpoint.at(bytes(destination), destinationHint, 0), false, INTRUDER));
            assertEquals("value", str(client.setMode(Mode.MASTER).get(source, sourceHint).get()));
            assertEquals(0, client.setMode(Mode.MASTER).getSize(destination, destinationHint, OWNER).get());

            MoveResult moved = move(MoveEndpoint.scalar(bytes(source), sourceHint),
                    MoveEndpoint.at(bytes(destination), destinationHint, 0), false, OWNER).get();
            assertTrue(moved.isSuccess(), lockType + ": " + moved.getMessage());
            assertFalse(client.setMode(Mode.MASTER).containsKey(source, sourceHint).get());
            assertEquals(1, client.setMode(Mode.MASTER).getSize(destination, destinationHint, OWNER).get());
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER)
                    .unlock(destination, destinationHint, OWNER).get());
            waitForCondition(() -> client.setMode(Mode.BACKUP).getSize(destination, destinationHint).get() == 1,
                    REPLICATION_TIMEOUT, Duration.ofMillis(20));
        }
    }

    @Test
    void writeAndGlobalLocksOnBothSidesAllowSameOwner() throws Exception {
        for (LockType lockType : List.of(LockType.WRITE_LOCK, LockType.GLOBAL)) {
            String source = key("move_cluster_both_source_" + lockType);
            String destination = key("move_cluster_both_destination_" + lockType);
            KeyHintData sourceHint = client.setMode(Mode.MASTER)
                    .createList(source, List.of(v("value"))).get();
            KeyHintData destinationHint = client.setMode(Mode.MASTER)
                    .createList(destination, samePartition(sourceHint), List.of()).get();
            awaitReplicated(source, sourceHint);
            awaitReplicated(destination, destinationHint);
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER)
                    .lock(source, sourceHint, lockType, OWNER, Duration.ofSeconds(30)).get());
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER)
                    .lock(destination, destinationHint, lockType, OWNER, Duration.ofSeconds(30)).get());

            assertDenied(move(MoveEndpoint.at(bytes(source), sourceHint, 0),
                    MoveEndpoint.at(bytes(destination), destinationHint, 0), false, INTRUDER));
            assertEquals(1, client.setMode(Mode.MASTER).getSize(source, sourceHint, OWNER).get());
            assertEquals(0, client.setMode(Mode.MASTER).getSize(destination, destinationHint, OWNER).get());

            MoveResult moved = move(MoveEndpoint.at(bytes(source), sourceHint, 0),
                    MoveEndpoint.at(bytes(destination), destinationHint, 0), false, OWNER).get();
            assertTrue(moved.isSuccess(), lockType + ": " + moved.getMessage());
            assertEquals(0, client.setMode(Mode.MASTER).getSize(source, sourceHint, OWNER).get());
            assertEquals(List.of("value"), client.setMode(Mode.MASTER)
                    .getList(destination, destinationHint, OWNER).get().stream().map(this::str).toList());
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER).unlock(source, sourceHint, OWNER).get());
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER)
                    .unlock(destination, destinationHint, OWNER).get());
            waitForCondition(() -> client.setMode(Mode.BACKUP).getSize(source, sourceHint).get() == 0
                            && client.setMode(Mode.BACKUP).getSize(destination, destinationHint).get() == 1,
                    REPLICATION_TIMEOUT, Duration.ofMillis(20));
        }
    }
}
