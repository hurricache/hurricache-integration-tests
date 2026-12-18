package com.hurricache.client.cluster.smart;

import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.Mode;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;
import com.hurricache.client.intf.Variant;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SmartClientMoveContainerMatrixTest extends ClusterMoveTestSupport {
    private enum Kind { SCALAR, VECTOR, LIST, QUEUE, MAP, ORDERED_MAP, ORDERED_SET, SET }

    @TestFactory
    Stream<DynamicTest> everySupportedSourceMovesToEveryDestinationOnMasterAndBackup() {
        return EnumSet.complementOf(EnumSet.of(Kind.SET)).stream().flatMap(source ->
                Arrays.stream(Kind.values()).map(destination -> DynamicTest.dynamicTest(
                        source + " -> " + destination,
                        () -> verifyMove(source, destination))));
    }

    private void verifyMove(Kind sourceKind, Kind destinationKind) throws Exception {
        String prefix = key("move_cluster_matrix_" + sourceKind + "_" + destinationKind);
        String source = prefix + "_source";
        String destination = prefix + "_destination";
        KeyHintData sourceHint = createSource(sourceKind, source);
        KeyHintData destinationHint = createDestination(destinationKind, destination, samePartition(sourceHint));
        awaitReplicated(source, sourceHint);
        if (destinationKind != Kind.SCALAR) awaitReplicated(destination, destinationHint);

        MoveResult result = move(sourceEndpoint(sourceKind, source, sourceHint),
                destinationEndpoint(destinationKind, destination, samePartition(sourceHint))).get();

        assertTrue(result.isSuccess(), sourceKind + " -> " + destinationKind + ": " + result.getMessage());
        assertEquals("job", str(returnedValue(result)));
        assertEquals(sourceHint.getWeek_hash(), result.getHint().getWeek_hash());
        assertTrue(result.getHint().hasStrongHash());
        if (sourceKind == Kind.SCALAR) {
            assertFalse(client.setMode(Mode.MASTER).containsKey(source, sourceHint).get());
            waitForCondition(() -> !client.setMode(Mode.BACKUP).containsKey(source, sourceHint).get(),
                    REPLICATION_TIMEOUT, Duration.ofMillis(20));
        } else {
            assertEquals(0, client.setMode(Mode.MASTER).getSize(source, sourceHint).get());
            waitForCondition(() -> client.setMode(Mode.BACKUP).getSize(source, sourceHint).get() == 0,
                    REPLICATION_TIMEOUT, Duration.ofMillis(20));
        }
        assertEquals("job", destinationValue(destinationKind, destination, result.getHint(), Mode.MASTER));
        if (destinationKind == Kind.ORDERED_SET) {
            assertEquals(11L, client.setMode(Mode.MASTER)
                    .getOrderedSet(destination, result.getHint()).get().getFirst().getOrder());
        }
        waitForCondition(() -> "job".equals(
                        destinationValue(destinationKind, destination, result.getHint(), Mode.BACKUP)),
                REPLICATION_TIMEOUT, Duration.ofMillis(20));
    }

    private Variant returnedValue(MoveResult result) {
        if (result.getValue() != null) return result.getValue();
        assertNotNull(result.getOrderedValue());
        return result.getOrderedValue().variant();
    }

    private KeyHintData createSource(Kind kind, String key) throws Exception {
        return switch (kind) {
            case SCALAR -> client.setMode(Mode.MASTER).create(key, v("job")).get();
            case VECTOR -> client.setMode(Mode.MASTER).createVector(key, List.of(v("job"))).get();
            case LIST -> client.setMode(Mode.MASTER).createList(key, List.of(v("job"))).get();
            case QUEUE -> client.setMode(Mode.MASTER).createQueue(key, List.of(v("job"))).get();
            case MAP -> client.setMode(Mode.MASTER)
                    .createMap(key, java.util.Map.of(p("source-field"), v("job"))).get();
            case ORDERED_MAP -> client.setMode(Mode.MASTER).createOrderedMap(key,
                    java.util.Map.of(op(7L, bytes("source-field")), v("job"))).get();
            case ORDERED_SET -> client.setMode(Mode.MASTER)
                    .createOrderedSet(key, List.of(ov(bytes("job"), 7L))).get();
            case SET -> throw new IllegalArgumentException("SET is destination-only");
        };
    }

    private KeyHintData createDestination(Kind kind, String key, KeyHintData placement) throws Exception {
        return switch (kind) {
            case SCALAR -> placement;
            case VECTOR -> client.setMode(Mode.MASTER).createVector(key, placement, List.of()).get();
            case LIST -> client.setMode(Mode.MASTER).createList(key, placement, List.of()).get();
            case QUEUE -> client.setMode(Mode.MASTER).createQueue(key, placement, List.of()).get();
            case MAP -> client.setMode(Mode.MASTER)
                    .createMap(key, placement, java.util.Map.of()).get();
            case ORDERED_MAP -> client.setMode(Mode.MASTER)
                    .createOrderedMap(key, placement, java.util.Map.of()).get();
            case ORDERED_SET -> client.setMode(Mode.MASTER)
                    .createOrderedSet(key, placement, List.of()).get();
            case SET -> client.setMode(Mode.MASTER).createSet(key, placement, List.of()).get();
        };
    }

    private MoveEndpoint sourceEndpoint(Kind kind, String key, KeyHintData hint) {
        return switch (kind) {
            case SCALAR -> MoveEndpoint.scalar(bytes(key), hint);
            case VECTOR, LIST, QUEUE -> MoveEndpoint.at(bytes(key), hint, 0);
            case MAP -> MoveEndpoint.keyed(bytes(key), hint, bytes("source-field"));
            case ORDERED_MAP -> MoveEndpoint.ordered(bytes(key), hint, op(7L, bytes("source-field")));
            case ORDERED_SET -> MoveEndpoint.ordered(bytes(key), hint, op(bytes("job"), 7L));
            case SET -> throw new IllegalArgumentException("SET is destination-only");
        };
    }

    private MoveEndpoint destinationEndpoint(Kind kind, String key, KeyHintData hint) {
        return switch (kind) {
            case SCALAR -> MoveEndpoint.scalar(bytes(key), hint);
            case VECTOR, LIST, QUEUE -> MoveEndpoint.at(bytes(key), hint, 0);
            case MAP -> MoveEndpoint.keyed(bytes(key), hint, bytes("destination-field"));
            case ORDERED_MAP -> MoveEndpoint.ordered(bytes(key), hint, op(11L, bytes("destination-field")));
            case ORDERED_SET -> MoveEndpoint.ordered(bytes(key), hint, op(new byte[0], 11L));
            case SET -> MoveEndpoint.setDestination(bytes(key), hint);
        };
    }

    private String destinationValue(Kind kind, String key, KeyHintData hint, Mode mode) throws Exception {
        client.setMode(mode);
        return switch (kind) {
            case SCALAR -> str(client.get(key, hint).get());
            case VECTOR -> str(client.getVector(key, hint).get().getFirst());
            case LIST -> str(client.getList(key, hint).get().getFirst());
            case QUEUE -> str(client.peekHead(key, hint).get());
            case MAP, ORDERED_MAP -> str(client.getInContainer(key, hint, bytes("destination-field")).get());
            case ORDERED_SET -> str(client.getOrderedSet(key, hint).get().getFirst().variant());
            case SET -> str(client.getSet(key, hint).get().getFirst());
        };
    }

    @Test
    void tailSentinelsPreservePlacementAndReplication() throws Exception {
        String source = key("move_cluster_tail_source");
        String destination = key("move_cluster_tail_destination");
        KeyHintData sourceHint = client.setMode(Mode.MASTER)
                .createVector(source, List.of(v("head"), v("tail"))).get();
        KeyHintData destinationHint = client.setMode(Mode.MASTER)
                .createQueue(destination, samePartition(sourceHint), List.of()).get();
        awaitReplicated(source, sourceHint);
        awaitReplicated(destination, destinationHint);

        MoveResult result = move(MoveEndpoint.atTail(bytes(source), sourceHint),
                MoveEndpoint.atTail(bytes(destination), destinationHint)).get();

        assertTrue(result.isSuccess(), result.getMessage());
        assertEquals("tail", str(result.getValue()));
        assertEquals(List.of("head"), client.setMode(Mode.MASTER)
                .getVector(source, sourceHint).get().stream().map(this::str).toList());
        assertEquals("tail", str(client.setMode(Mode.MASTER).peekTail(destination, result.getHint()).get()));
        waitForCondition(() -> "tail".equals(str(client.setMode(Mode.BACKUP)
                        .peekTail(destination, result.getHint()).get())),
                REPLICATION_TIMEOUT, Duration.ofMillis(20));
    }

    @Test
    void orderedMapSupportsKeyOnlyAndWeightOnlySourceSelectors() throws Exception {
        String source = key("move_cluster_ordered_selectors");
        KeyHintData sourceHint = client.setMode(Mode.MASTER).createOrderedMap(source, java.util.Map.of(
                op(1L, bytes("first")), v("one"),
                op(2L, bytes("second")), v("two"))).get();
        awaitReplicated(source, sourceHint);

        MoveResult byKey = move(MoveEndpoint.keyed(bytes(source), sourceHint, bytes("first")),
                MoveEndpoint.scalar(bytes(source + ":by-key"), samePartition(sourceHint))).get();
        MoveResult byWeight = move(MoveEndpoint.ordered(bytes(source), sourceHint, op(new byte[0], 2L)),
                MoveEndpoint.scalar(bytes(source + ":by-weight"), samePartition(sourceHint))).get();

        assertTrue(byKey.isSuccess(), byKey.getMessage());
        assertTrue(byWeight.isSuccess(), byWeight.getMessage());
        assertEquals("one", str(byKey.getValue()));
        assertEquals("two", str(byWeight.getValue()));
        assertEquals(0, client.setMode(Mode.MASTER).getSize(source, sourceHint).get());
        waitForCondition(() -> client.setMode(Mode.BACKUP).getSize(source, sourceHint).get() == 0,
                REPLICATION_TIMEOUT, Duration.ofMillis(20));
    }
}
