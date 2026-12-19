package com.hurricache.client.cluster.smart;

import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.Mode;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SmartClientSwapMatrixTest extends ClusterMoveTestSupport {
    private enum Kind { SCALAR, VECTOR, LIST, QUEUE, MAP, ORDERED_MAP }

    @TestFactory
    Stream<DynamicTest> everySupportedTypeSwapsOnMasterAndBackup() {
        return Arrays.stream(Kind.values()).flatMap(source -> Arrays.stream(Kind.values())
                .map(destination -> DynamicTest.dynamicTest(source + " <-> " + destination,
                        () -> verifySwap(source, destination))));
    }

    private void verifySwap(Kind sourceKind, Kind destinationKind) throws Exception {
        String source = key("swap_cluster_matrix_" + sourceKind + "_source");
        String destination = key("swap_cluster_matrix_" + destinationKind + "_destination");
        KeyHintData sourceHint = create(sourceKind, source, null, "left");
        KeyHintData destinationHint = create(destinationKind, destination, samePartition(sourceHint), "right");
        awaitReplicated(source, sourceHint);
        awaitReplicated(destination, destinationHint);

        MoveResult result = client.setMode(Mode.MASTER).swap(endpoint(sourceKind, source, sourceHint),
                endpoint(destinationKind, destination, destinationHint), false, 0, TIMEOUT).get();

        assertTrue(result.isSuccess(), sourceKind + " <-> " + destinationKind + ": " + result.getMessage());
        assertValue(sourceKind, source, sourceHint, "right", Mode.MASTER);
        assertValue(destinationKind, destination, destinationHint, "left", Mode.MASTER);
        waitForCondition(() -> "right".equals(value(sourceKind, source, sourceHint, Mode.BACKUP))
                        && "left".equals(value(destinationKind, destination, destinationHint, Mode.BACKUP)),
                REPLICATION_TIMEOUT, Duration.ofMillis(20));
    }

    private KeyHintData create(Kind kind, String key, KeyHintData hint, String value) throws Exception {
        client.setMode(Mode.MASTER);
        return switch (kind) {
            case SCALAR -> client.create(key, hint, v(value)).get();
            case VECTOR -> client.createVector(key, hint, List.of(v(value))).get();
            case LIST -> client.createList(key, hint, List.of(v(value))).get();
            case QUEUE -> client.createQueue(key, hint, List.of(v(value))).get();
            case MAP -> client.createMap(key, hint, java.util.Map.of(p("field"), v(value))).get();
            case ORDERED_MAP -> client.createOrderedMap(key, hint,
                    java.util.Map.of(op(7L, bytes("field")), v(value))).get();
        };
    }

    private MoveEndpoint endpoint(Kind kind, String key, KeyHintData hint) {
        return switch (kind) {
            case SCALAR -> MoveEndpoint.scalar(bytes(key), hint);
            case VECTOR, LIST, QUEUE -> MoveEndpoint.at(bytes(key), hint, 0);
            case MAP -> MoveEndpoint.keyed(bytes(key), hint, bytes("field"));
            case ORDERED_MAP -> MoveEndpoint.ordered(bytes(key), hint, op(7L, bytes("field")));
        };
    }

    private String value(Kind kind, String key, KeyHintData hint, Mode mode) throws Exception {
        client.setMode(mode);
        return switch (kind) {
            case SCALAR -> str(client.get(key, hint).get());
            case VECTOR -> str(client.getVector(key, hint).get().getFirst());
            case LIST -> str(client.getList(key, hint).get().getFirst());
            case QUEUE -> str(client.peekHead(key, hint).get());
            case MAP, ORDERED_MAP -> str(client.getInContainer(key, hint, bytes("field")).get());
        };
    }

    private void assertValue(Kind kind, String key, KeyHintData hint, String expected, Mode mode) throws Exception {
        assertEquals(expected, value(kind, key, hint, expected.isEmpty() ? Mode.MASTER : mode));
        if (kind == Kind.ORDERED_MAP) {
            assertEquals(7L, client.getOrderedMap(key, hint).get().keySet().iterator().next().getOrder());
        }
    }

    @Test
    void selfSwapIsSuccessfulAndDoesNotChangeReplicas() throws Exception {
        String scalar = key("swap_cluster_self_scalar");
        KeyHintData hint = client.setMode(Mode.MASTER).create(scalar, v("value")).get();
        awaitReplicated(scalar, hint);

        MoveResult result = client.setMode(Mode.MASTER).swap(MoveEndpoint.scalar(bytes(scalar), hint),
                MoveEndpoint.scalar(bytes(scalar), hint)).get();

        assertTrue(result.isSuccess(), result.getMessage());
        assertEquals("value", str(client.setMode(Mode.MASTER).get(scalar, hint).get()));
        assertEquals("value", str(client.setMode(Mode.BACKUP).get(scalar, hint).get()));
    }

    @Test
    void sequenceAndMapSwapInternallyAndReplicate() throws Exception {
        String list = key("swap_cluster_internal_list");
        KeyHintData hint = client.setMode(Mode.MASTER).createList(list, List.of(v("a"), v("b"), v("c"))).get();
        awaitReplicated(list, hint);

        assertTrue(client.setMode(Mode.MASTER).swap(MoveEndpoint.at(bytes(list), hint, 0),
                MoveEndpoint.atTail(bytes(list), hint)).get().isSuccess());

        assertEquals(List.of("c", "b", "a"), client.setMode(Mode.MASTER)
                .getList(list, hint).get().stream().map(this::str).toList());
        waitForCondition(() -> client.setMode(Mode.BACKUP).getList(list, hint).get()
                        .stream().map(this::str).toList().equals(List.of("c", "b", "a")),
                REPLICATION_TIMEOUT, Duration.ofMillis(20));
    }
}
