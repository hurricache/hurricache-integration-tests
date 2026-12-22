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
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SmartClientSwapFailureAndLockTest extends ClusterMoveTestSupport {
    private static final int OWNER = 100;
    private static final int INTRUDER = 200;

    private CompletableFuture<MoveResult> swap(MoveEndpoint source, MoveEndpoint destination, int clientId) {
        return client.setMode(Mode.MASTER).swap(source, destination, false, clientId, TIMEOUT);
    }

    private String debugCall(Callable<?> call) {
        try {
            return String.valueOf(call.call());
        } catch (Exception e) {
            return "ERROR " + e;
        }
    }

    @Test
    void missingKeysAndElementsHaveDistinctStatuses() throws Exception {
        String destination = key("swap_cluster_missing_destination");
        KeyHintData destinationHint = client.setMode(Mode.MASTER).create(destination, v("destination")).get();
        awaitReplicated(destination, destinationHint);
        KeyHintData missingSourceHint = KeyHintData.of(999999, destinationHint.getWeek_hash());
        assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_SRC_NOT_FOUND,
                swap(MoveEndpoint.scalar(bytes(key("swap_cluster_missing_source")), missingSourceHint),
                        MoveEndpoint.scalar(bytes(destination), destinationHint), 0).get().getStatus());

        String source = key("swap_cluster_existing_source");
        KeyHintData sourceHint = client.setMode(Mode.MASTER).create(source, v("source")).get();
        awaitReplicated(source, sourceHint);
        assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_DST_NOT_FOUND,
                swap(MoveEndpoint.scalar(bytes(source), sourceHint),
                        MoveEndpoint.scalar(bytes(key("swap_cluster_absent_destination")), samePartition(sourceHint)), 0)
                        .get().getStatus());
        assertEquals("source", str(client.setMode(Mode.MASTER).get(source, sourceHint).get()));

        String map = key("swap_cluster_missing_map_elements");
        KeyHintData mapHint = client.setMode(Mode.MASTER)
                .createMap(map, java.util.Map.of(p("present"), v("value"))).get();
        awaitReplicated(map, mapHint);
        assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_SRC_NOT_FOUND,
                swap(MoveEndpoint.keyed(bytes(map), mapHint, bytes("absent")),
                        MoveEndpoint.keyed(bytes(map), mapHint, bytes("present")), 0).get().getStatus());
        assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_DST_NOT_FOUND,
                swap(MoveEndpoint.keyed(bytes(map), mapHint, bytes("present")),
                        MoveEndpoint.keyed(bytes(map), mapHint, bytes("absent")), 0).get().getStatus());
    }

    @Test
    void setAndOrderedSetAreRejected() throws Exception {
        String scalar = key("swap_cluster_unsupported_scalar");
        KeyHintData scalarHint = client.setMode(Mode.MASTER).create(scalar, v("scalar")).get();
        awaitReplicated(scalar, scalarHint);
        String set = key("swap_cluster_unsupported_set");
        KeyHintData setHint = client.setMode(Mode.MASTER)
                .createSet(set, samePartition(scalarHint), List.of(v("value"))).get();
        awaitReplicated(set, setHint);
        MoveResult result = swap(MoveEndpoint.scalar(bytes(scalar), scalarHint),
                MoveEndpoint.keyed(bytes(set), setHint, bytes("value")), 0).get();
        if (result.getStatus() != com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE) {
            System.out.println("SWAP DEBUG result=" + result.getStatus() + ", message=" + result.getMessage()
                    + ", scalarHint=" + scalarHint + ", setHint=" + setHint
                    + ", scalarMasterExists=" + debugCall(() -> client.setMode(Mode.MASTER)
                            .containsKey(scalar, scalarHint).get())
                    + ", scalarBackupExists=" + debugCall(() -> client.setMode(Mode.BACKUP)
                            .containsKey(scalar, scalarHint).get())
                    + ", setMasterExists=" + debugCall(() -> client.setMode(Mode.MASTER)
                            .containsKey(set, setHint).get()));
        }
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, result.getStatus());

        String ordered = key("swap_cluster_unsupported_ordered");
        KeyHintData orderedHint = client.setMode(Mode.MASTER).createOrderedSet(ordered, samePartition(scalarHint),
                List.of(ov(bytes("value"), 7L))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE,
                swap(MoveEndpoint.scalar(bytes(scalar), scalarHint),
                        MoveEndpoint.ordered(bytes(ordered), orderedHint, op(bytes("value"), 7L)), 0)
                        .get().getStatus());
        assertEquals("scalar", str(client.setMode(Mode.MASTER).get(scalar, scalarHint).get()));
    }

    @Test
    void invalidSelectorsDoNotChangeReplicas() throws Exception {
        String list = key("swap_cluster_invalid_list");
        KeyHintData listHint = client.setMode(Mode.MASTER).createList(list, List.of(v("value"))).get();
        awaitReplicated(list, listHint);
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE,
                swap(MoveEndpoint.scalar(bytes(list), listHint), MoveEndpoint.at(bytes(list), listHint, 0), 0)
                        .get().getStatus());
        assertEquals(1, client.setMode(Mode.MASTER).getSize(list, listHint).get());
        assertEquals(1, client.setMode(Mode.BACKUP).getSize(list, listHint).get());
    }

    @Test
    void expiredDestinationIsNotFoundWithoutChangingSource() throws Exception {
        String source = key("swap_cluster_expired_source");
        KeyHintData sourceHint = client.setMode(Mode.MASTER).create(source, v("source")).get();
        awaitReplicated(source, sourceHint);
        String destination = key("swap_cluster_expired_destination");
        KeyHintData destinationHint = client.setMode(Mode.MASTER).create(destination, samePartition(sourceHint),
                v("destination"), Duration.ofMillis(50), 0, TIMEOUT).get();
        awaitReplicated(destination, destinationHint);
        waitForCondition(() -> !client.setMode(Mode.MASTER).containsKey(destination, destinationHint).get());
        assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_DST_NOT_FOUND,
                swap(MoveEndpoint.scalar(bytes(source), sourceHint),
                        MoveEndpoint.scalar(bytes(destination), destinationHint), 0).get().getStatus());
        assertEquals("source", str(client.setMode(Mode.MASTER).get(source, sourceHint).get()));
        assertEquals("source", str(client.setMode(Mode.BACKUP).get(source, sourceHint).get()));
    }

    @Test
    void readLocksRejectBothSidesWithoutMutation() throws Exception {
        for (boolean lockSource : List.of(true, false)) {
            String source = key("swap_cluster_read_source");
            KeyHintData sourceHint = client.setMode(Mode.MASTER).create(source, v("left")).get();
            String destination = key("swap_cluster_read_destination");
            KeyHintData destinationHint = client.setMode(Mode.MASTER)
                    .create(destination, samePartition(sourceHint), v("right")).get();
            String locked = lockSource ? source : destination;
            KeyHintData lockedHint = lockSource ? sourceHint : destinationHint;
            awaitReplicated(source, sourceHint);
            awaitReplicated(destination, destinationHint);
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER)
                    .lock(locked, lockedHint, LockType.READ_LOCK, OWNER, Duration.ofSeconds(30)).get());

            assertDenied(swap(MoveEndpoint.scalar(bytes(source), sourceHint),
                    MoveEndpoint.scalar(bytes(destination), destinationHint), OWNER));
            assertDenied(swap(MoveEndpoint.scalar(bytes(source), sourceHint),
                    MoveEndpoint.scalar(bytes(destination), destinationHint), INTRUDER));
            assertEquals("left", str(client.setMode(Mode.MASTER).get(source, sourceHint).get()));
            assertEquals("right", str(client.setMode(Mode.MASTER).get(destination, destinationHint).get()));

            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER).unlock(locked, lockedHint, OWNER).get());
            MoveResult result = swap(MoveEndpoint.scalar(bytes(source), sourceHint),
                    MoveEndpoint.scalar(bytes(destination), destinationHint), OWNER).get();
            assertTrue(result.isSuccess(), result.getMessage());
            waitForCondition(() -> "right".equals(str(client.setMode(Mode.BACKUP).get(source, sourceHint).get()))
                            && "left".equals(str(client.setMode(Mode.BACKUP).get(destination, destinationHint).get())),
                    REPLICATION_TIMEOUT, Duration.ofMillis(20));
        }
    }

    @Test
    void writeAndGlobalLocksAllowOwnerAndRejectIntruder() throws Exception {
        for (LockType lockType : List.of(LockType.WRITE_LOCK, LockType.GLOBAL)) {
            String source = key("swap_cluster_source_" + lockType);
            KeyHintData sourceHint = client.setMode(Mode.MASTER).createList(source, List.of(v("left"))).get();
            String destination = key("swap_cluster_destination_" + lockType);
            KeyHintData destinationHint = client.setMode(Mode.MASTER)
                    .createList(destination, samePartition(sourceHint), List.of(v("right"))).get();
            awaitReplicated(source, sourceHint);
            awaitReplicated(destination, destinationHint);
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER)
                    .lock(destination, destinationHint, lockType, OWNER, Duration.ofSeconds(30)).get());

            assertDenied(swap(MoveEndpoint.at(bytes(source), sourceHint, 0),
                    MoveEndpoint.at(bytes(destination), destinationHint, 0), INTRUDER));
            assertEquals("left", str(client.setMode(Mode.MASTER).getList(source, sourceHint).get().getFirst()));

            MoveResult result = swap(MoveEndpoint.at(bytes(source), sourceHint, 0),
                    MoveEndpoint.at(bytes(destination), destinationHint, 0), OWNER).get();
            assertTrue(result.isSuccess(), lockType + ": " + result.getMessage());
            assertEquals("right", str(client.setMode(Mode.MASTER).getList(source, sourceHint).get().getFirst()));
            assertEquals("left", str(client.setMode(Mode.MASTER)
                    .getList(destination, destinationHint, OWNER).get().getFirst()));
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER).unlock(destination, destinationHint, OWNER).get());
            waitForCondition(() -> client.setMode(Mode.BACKUP).getList(source, sourceHint).get()
                            .getFirst().bytesValue()[0] == 'r',
                    REPLICATION_TIMEOUT, Duration.ofMillis(20));
        }
    }

    @Test
    void writeAndGlobalLocksOnBothSidesAllowSameOwner() throws Exception {
        for (LockType lockType : List.of(LockType.WRITE_LOCK, LockType.GLOBAL)) {
            String source = key("swap_cluster_both_source_" + lockType);
            String destination = key("swap_cluster_both_destination_" + lockType);
            KeyHintData sourceHint = client.setMode(Mode.MASTER)
                    .createList(source, List.of(v("left"))).get();
            KeyHintData destinationHint = client.setMode(Mode.MASTER)
                    .createList(destination, samePartition(sourceHint), List.of(v("right"))).get();
            awaitReplicated(source, sourceHint);
            awaitReplicated(destination, destinationHint);
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER)
                    .lock(source, sourceHint, lockType, OWNER, Duration.ofSeconds(30)).get());
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER)
                    .lock(destination, destinationHint, lockType, OWNER, Duration.ofSeconds(30)).get());

            assertDenied(swap(MoveEndpoint.at(bytes(source), sourceHint, 0),
                    MoveEndpoint.at(bytes(destination), destinationHint, 0), INTRUDER));
            assertEquals("left", str(client.setMode(Mode.MASTER).getList(source, sourceHint, OWNER).get().getFirst()));
            assertEquals("right", str(client.setMode(Mode.MASTER)
                    .getList(destination, destinationHint, OWNER).get().getFirst()));

            MoveResult result = swap(MoveEndpoint.at(bytes(source), sourceHint, 0),
                    MoveEndpoint.at(bytes(destination), destinationHint, 0), OWNER).get();
            assertTrue(result.isSuccess(), lockType + ": " + result.getMessage());
            assertEquals("right", str(client.setMode(Mode.MASTER).getList(source, sourceHint, OWNER).get().getFirst()));
            assertEquals("left", str(client.setMode(Mode.MASTER)
                    .getList(destination, destinationHint, OWNER).get().getFirst()));
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER).unlock(source, sourceHint, OWNER).get());
            assertEquals(LockStatus.OK, client.setMode(Mode.MASTER)
                    .unlock(destination, destinationHint, OWNER).get());
            waitForCondition(() -> "right".equals(str(client.setMode(Mode.BACKUP).getList(source, sourceHint).get()
                            .getFirst()))
                            && "left".equals(str(client.setMode(Mode.BACKUP)
                            .getList(destination, destinationHint).get().getFirst())),
                    REPLICATION_TIMEOUT, Duration.ofMillis(20));
        }
    }
}