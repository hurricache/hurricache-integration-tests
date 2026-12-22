package com.hurricache.client.standalone.simple;

import com.hurricache.TestBase;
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
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class MoveLockProtectionTest extends TestBase {
    private static final int OWNER = 100;
    private static final int INTRUDER = 200;
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private String key(String prefix) {
        return prefix + "_" + UUID.randomUUID();
    }

    private CompletableFuture<MoveResult> move(MoveEndpoint source, MoveEndpoint destination, int clientId) {
        return client.move(source, destination, true, false, clientId, TIMEOUT);
    }

    @Test
    void readLockOnSourceRejectsEvenOwnerUntilUnlocked() throws Exception {
        String source = key("move_lock_read_source");
        String destination = key("move_lock_read_destination");
        client.create(source, v("value")).get();
        assertEquals(LockStatus.OK,
                client.lock(source, LockType.READ_LOCK, OWNER, Duration.ofSeconds(30)).get());

        assertDenied(move(MoveEndpoint.scalar(source), MoveEndpoint.scalar(destination), OWNER));
        assertDenied(move(MoveEndpoint.scalar(source), MoveEndpoint.scalar(destination), INTRUDER));

        assertEquals("value", str(client.get(source, OWNER).get()));
        assertFalse(client.containsKey(destination).get());
        assertEquals(LockStatus.OK, client.unlock(source, OWNER).get());
        MoveResult moved = move(MoveEndpoint.scalar(source), MoveEndpoint.scalar(destination), OWNER).get();
        assertTrue(moved.isSuccess(), moved.getMessage());
        assertEquals("value", str(client.get(destination).get()));
    }

    @Test
    void writeAndGlobalSourceLocksAllowOwnerAndRejectIntruder() throws Exception {
        for (LockType lockType : List.of(LockType.WRITE_LOCK, LockType.GLOBAL)) {
            String source = key("move_lock_source_" + lockType);
            String destination = key("move_lock_destination_" + lockType);
            client.createList(source, List.of(v("value"))).get();
            assertEquals(LockStatus.OK,
                    client.lock(source, lockType, OWNER, Duration.ofSeconds(30)).get());

            assertDenied(move(MoveEndpoint.at(source, 0), MoveEndpoint.scalar(destination), INTRUDER));
            assertEquals(1, client.getSize(source, OWNER).get());
            assertFalse(client.containsKey(destination).get());

            MoveResult moved = move(MoveEndpoint.at(source, 0), MoveEndpoint.scalar(destination), OWNER).get();
            assertTrue(moved.isSuccess(), lockType + ": " + moved.getMessage());
            assertEquals(0, client.getSize(source, OWNER).get());
            assertEquals("value", str(client.get(destination).get()));
            assertEquals(LockStatus.OK, client.unlock(source, OWNER).get());
        }
    }

    @Test
    void readLockOnDestinationRejectsMoveWithoutConsumingSource() throws Exception {
        String source = key("move_lock_destination_read_source");
        String destination = key("move_lock_destination_read_target");
        client.create(source, v("value")).get();
        client.createList(destination, List.of()).get();
        assertEquals(LockStatus.OK,
                client.lock(destination, LockType.READ_LOCK, OWNER, Duration.ofSeconds(30)).get());

        assertDenied(move(MoveEndpoint.scalar(source), MoveEndpoint.at(destination, 0), OWNER));
        assertDenied(move(MoveEndpoint.scalar(source), MoveEndpoint.at(destination, 0), INTRUDER));

        assertEquals("value", str(client.get(source).get()));
        assertEquals(0, client.getSize(destination, OWNER).get());
        assertEquals(LockStatus.OK, client.unlock(destination, OWNER).get());
        MoveResult moved = move(MoveEndpoint.scalar(source), MoveEndpoint.at(destination, 0), OWNER).get();
        assertTrue(moved.isSuccess(), moved.getMessage());
        assertEquals(List.of("value"), client.getList(destination).get().stream().map(this::str).toList());
    }

    @Test
    void writeAndGlobalDestinationLocksAllowOwnerAndRejectIntruder() throws Exception {
        for (LockType lockType : List.of(LockType.WRITE_LOCK, LockType.GLOBAL)) {
            String source = key("move_lock_destination_source_" + lockType);
            String destination = key("move_lock_destination_target_" + lockType);
            client.create(source, v("value")).get();
            client.createList(destination, List.of()).get();
            assertEquals(LockStatus.OK,
                    client.lock(destination, lockType, OWNER, Duration.ofSeconds(30)).get());

            assertDenied(move(MoveEndpoint.scalar(source), MoveEndpoint.at(destination, 0), INTRUDER));
            assertEquals("value", str(client.get(source).get()));
            assertEquals(0, client.getSize(destination, OWNER).get());

            MoveResult moved = move(MoveEndpoint.scalar(source), MoveEndpoint.at(destination, 0), OWNER).get();
            assertTrue(moved.isSuccess(), lockType + ": " + moved.getMessage());
            assertFalse(client.containsKey(source).get());
            assertEquals(1, client.getSize(destination, OWNER).get());
            assertEquals(LockStatus.OK, client.unlock(destination, OWNER).get());
        }
    }

    @Test
    void writeAndGlobalLocksOnBothSidesAllowSameOwner() throws Exception {
        for (LockType lockType : List.of(LockType.WRITE_LOCK, LockType.GLOBAL)) {
            String source = key("move_lock_both_source_" + lockType);
            String destination = key("move_lock_both_destination_" + lockType);
            client.createList(source, List.of(v("value"))).get();
            client.createList(destination, List.of()).get();
            assertEquals(LockStatus.OK,
                    client.lock(source, lockType, OWNER, Duration.ofSeconds(30)).get());
            assertEquals(LockStatus.OK,
                    client.lock(destination, lockType, OWNER, Duration.ofSeconds(30)).get());

            assertDenied(move(MoveEndpoint.at(source, 0), MoveEndpoint.at(destination, 0), INTRUDER));
            assertEquals(1, client.getSize(source, OWNER).get());
            assertEquals(0, client.getSize(destination, OWNER).get());

            MoveResult moved = move(MoveEndpoint.at(source, 0), MoveEndpoint.at(destination, 0), OWNER).get();
            assertTrue(moved.isSuccess(), lockType + ": " + moved.getMessage());
            assertEquals(0, client.getSize(source, OWNER).get());
            assertEquals(List.of("value"),
                    client.getList(destination, OWNER).get().stream().map(this::str).toList());
            assertEquals(LockStatus.OK, client.unlock(source, OWNER).get());
            assertEquals(LockStatus.OK, client.unlock(destination, OWNER).get());
        }
    }
}
