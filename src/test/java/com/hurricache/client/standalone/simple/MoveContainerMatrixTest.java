package com.hurricache.client.standalone.simple;

import com.hurricache.TestBase;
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
import java.util.UUID;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class MoveContainerMatrixTest extends TestBase {
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private enum Kind { SCALAR, VECTOR, LIST, QUEUE, MAP, ORDERED_MAP, ORDERED_SET, SET }

    @TestFactory
    Stream<DynamicTest> everySupportedSourceMovesToEveryDestination() {
        return EnumSet.complementOf(EnumSet.of(Kind.SET)).stream().flatMap(source ->
                Arrays.stream(Kind.values()).map(destination -> DynamicTest.dynamicTest(
                        source + " -> " + destination,
                        () -> verifyMove(source, destination))));
    }

    private void verifyMove(Kind sourceKind, Kind destinationKind) throws Exception {
        String prefix = "move_matrix_" + sourceKind + "_" + destinationKind + "_" + UUID.randomUUID();
        String source = prefix + "_source";
        String destination = prefix + "_destination";
        createSource(sourceKind, source);
        createDestination(destinationKind, destination);

        MoveResult result = client.move(sourceEndpoint(sourceKind, source),
                destinationEndpoint(destinationKind, destination), true, true, 0, TIMEOUT).get();

        assertTrue(result.isSuccess(), sourceKind + " -> " + destinationKind + ": " + result.getMessage());
        assertEquals("job", str(returnedValue(result)));
        if (sourceKind == Kind.SCALAR) {
            assertFalse(client.containsKey(source).get());
        } else {
            assertEquals(0, client.getSize(source).get());
        }
        verifyDestination(destinationKind, destination);
    }

    private Variant returnedValue(MoveResult result) {
        if (result.getValue() != null) return result.getValue();
        assertNotNull(result.getOrderedValue());
        return result.getOrderedValue().variant();
    }

    private void createSource(Kind kind, String key) throws Exception {
        switch (kind) {
            case SCALAR -> client.create(key, v("job")).get();
            case VECTOR -> client.createVector(key, List.of(v("job"))).get();
            case LIST -> client.createList(key, List.of(v("job"))).get();
            case QUEUE -> client.createQueue(key, List.of(v("job"))).get();
            case MAP -> client.createMap(key, java.util.Map.of(p("source-field"), v("job"))).get();
            case ORDERED_MAP -> client.createOrderedMap(key,
                    java.util.Map.of(op(7L, bytes("source-field")), v("job"))).get();
            case ORDERED_SET -> client.createOrderedSet(key, List.of(ov(bytes("job"), 7L))).get();
            case SET -> client.createSet(key, List.of(v("job"))).get();
        }
    }

    private void createDestination(Kind kind, String key) throws Exception {
        switch (kind) {
            case SCALAR -> { }
            case VECTOR -> client.createVector(key, List.of()).get();
            case LIST -> client.createList(key, List.of()).get();
            case QUEUE -> client.createQueue(key, List.of()).get();
            case MAP -> client.createMap(key, java.util.Map.of()).get();
            case ORDERED_MAP -> client.createOrderedMap(key, java.util.Map.of()).get();
            case ORDERED_SET -> client.createOrderedSet(key, List.of()).get();
            case SET -> client.createSet(key, List.of()).get();
        }
    }

    private MoveEndpoint sourceEndpoint(Kind kind, String key) {
        return switch (kind) {
            case SCALAR -> MoveEndpoint.scalar(key);
            case VECTOR, LIST, QUEUE -> MoveEndpoint.at(key, 0);
            case MAP -> MoveEndpoint.keyed(key, "source-field");
            case ORDERED_MAP -> MoveEndpoint.ordered(key, op(7L, bytes("source-field")));
            case ORDERED_SET -> MoveEndpoint.ordered(key, op(bytes("job"), 7L));
            case SET -> MoveEndpoint.setDestination(key);
        };
    }

    private MoveEndpoint destinationEndpoint(Kind kind, String key) {
        return switch (kind) {
            case SCALAR -> MoveEndpoint.scalar(key);
            case VECTOR, LIST, QUEUE -> MoveEndpoint.at(key, 0);
            case MAP -> MoveEndpoint.keyed(key, "destination-field");
            case ORDERED_MAP -> MoveEndpoint.ordered(key, op(11L, bytes("destination-field")));
            case ORDERED_SET -> MoveEndpoint.ordered(key, op(new byte[0], 11L));
            case SET -> MoveEndpoint.setDestination(key);
        };
    }

    private void verifyDestination(Kind kind, String key) throws Exception {
        switch (kind) {
            case SCALAR -> assertEquals("job", str(client.get(key).get()));
            case VECTOR, LIST, QUEUE, SET -> assertEquals(1, client.getSize(key).get());
            case MAP, ORDERED_MAP -> assertEquals("job",
                    str(client.getInContainer(key, bytes("destination-field")).get()));
            case ORDERED_SET -> {
                var values = client.getOrderedSet(key).get();
                assertEquals(1, values.size());
                assertEquals(11L, values.getFirst().getOrder());
                assertEquals("job", str(values.getFirst().variant()));
            }
        }
    }

    @Test
    void tailSentinelsMoveBetweenSequenceContainers() throws Exception {
        String source = "move_tail_source_" + UUID.randomUUID();
        String destination = "move_tail_destination_" + UUID.randomUUID();
        client.createVector(source, List.of(v("head"), v("tail"))).get();
        client.createQueue(destination, List.of()).get();

        MoveResult result = client.move(MoveEndpoint.atTail(source), MoveEndpoint.atTail(destination),
                true, true, 0, TIMEOUT).get();

        assertTrue(result.isSuccess(), result.getMessage());
        assertEquals("tail", str(result.getValue()));
        assertEquals(List.of("head"), client.getVector(source).get().stream().map(this::str).toList());
        assertEquals("tail", str(client.peekTail(destination).get()));
    }

    @Test
    void orderedMapSupportsKeyOnlyAndWeightOnlySourceSelectors() throws Exception {
        String source = "move_ordered_selectors_" + UUID.randomUUID();
        client.createOrderedMap(source, java.util.Map.of(
                op(1L, bytes("first")), v("one"),
                op(2L, bytes("second")), v("two"))).get();

        MoveResult byKey = client.move(MoveEndpoint.keyed(source, "first"),
                MoveEndpoint.scalar(source + ":by-key"), true, true, 0, TIMEOUT).get();
        MoveResult byWeight = client.move(MoveEndpoint.ordered(source, op(new byte[0], 2L)),
                MoveEndpoint.scalar(source + ":by-weight"), true, true, 0, TIMEOUT).get();

        assertTrue(byKey.isSuccess(), byKey.getMessage());
        assertTrue(byWeight.isSuccess(), byWeight.getMessage());
        assertEquals("one", str(byKey.getValue()));
        assertEquals("two", str(byWeight.getValue()));
        assertEquals(0, client.getSize(source).get());
    }
}
