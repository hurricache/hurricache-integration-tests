package com.hurricache.client.standalone.simple;

import com.hurricache.TestBase;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestFactory;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SwapOperationsTest extends TestBase {
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private enum Kind { SCALAR, VECTOR, LIST, QUEUE, MAP, ORDERED_MAP }

    private String key(String prefix) {
        return prefix + "_" + UUID.randomUUID();
    }

    private KeyHintData samePartition(KeyHintData source) {
        return KeyHintData.of(null, source.getWeek_hash());
    }

    @TestFactory
    Stream<DynamicTest> everySupportedTypeSwapsWithEveryDestination() {
        return Arrays.stream(Kind.values()).flatMap(source -> Arrays.stream(Kind.values())
                .map(destination -> DynamicTest.dynamicTest(source + " <-> " + destination,
                        () -> verifySwap(source, destination))));
    }

    private void verifySwap(Kind sourceKind, Kind destinationKind) throws Exception {
        String source = key("swap_matrix_" + sourceKind + "_source");
        String destination = key("swap_matrix_" + destinationKind + "_destination");
        KeyHintData sourceHint = create(sourceKind, source, null, "left");
        KeyHintData destinationHint = create(destinationKind, destination, samePartition(sourceHint), "right");

        MoveResult result = client.swap(endpoint(sourceKind, source, sourceHint, true),
                endpoint(destinationKind, destination, destinationHint, false), false, 0, TIMEOUT).get();

        assertTrue(result.isSuccess(), sourceKind + " <-> " + destinationKind + ": " + result.getMessage());
        assertNull(result.getValue());
        assertValue(sourceKind, source, sourceHint, "right", true);
        assertValue(destinationKind, destination, destinationHint, "left", false);
    }

    private KeyHintData create(Kind kind, String key, KeyHintData hint, String value) throws Exception {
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

    private MoveEndpoint endpoint(Kind kind, String key, KeyHintData hint, boolean source) {
        return switch (kind) {
            case SCALAR -> MoveEndpoint.scalar(bytes(key), hint);
            case VECTOR, LIST, QUEUE -> MoveEndpoint.at(bytes(key), hint, 0);
            case MAP -> MoveEndpoint.keyed(bytes(key), hint, bytes("field"));
            case ORDERED_MAP -> MoveEndpoint.ordered(bytes(key), hint,
                    op(source ? 7L : 7L, bytes("field")));
        };
    }

    private void assertValue(Kind kind, String key, KeyHintData hint, String expected, boolean source) throws Exception {
        switch (kind) {
            case SCALAR -> assertEquals(expected, str(client.get(key, hint).get()));
            case VECTOR -> assertEquals(expected, str(client.getVector(key, hint).get().getFirst()));
            case LIST -> assertEquals(expected, str(client.getList(key, hint).get().getFirst()));
            case QUEUE -> assertEquals(expected, str(client.peekHead(key, hint).get()));
            case MAP, ORDERED_MAP -> assertEquals(expected, str(client.getInContainer(key, hint, bytes("field")).get()));
        }
        if (kind == Kind.ORDERED_MAP) {
            assertEquals(7L, client.getOrderedMap(key, hint).get().keySet().iterator().next().getOrder());
        }
    }

    @Test
    void selfSwapIsSuccessfulNoOp() throws Exception {
        String scalar = key("swap_self_scalar");
        KeyHintData hint = client.create(scalar, v("value")).get();
        MoveResult result = client.swap(MoveEndpoint.scalar(bytes(scalar), hint),
                MoveEndpoint.scalar(bytes(scalar), hint)).get();
        assertTrue(result.isSuccess(), result.getMessage());
        assertEquals("value", str(client.get(scalar, hint).get()));

        String list = key("swap_self_list");
        KeyHintData listHint = client.createList(list, List.of(v("value"))).get();
        assertTrue(client.swap(MoveEndpoint.at(bytes(list), listHint, 0),
                MoveEndpoint.atTail(bytes(list), listHint)).get().isSuccess());
        assertEquals(List.of("value"), client.getList(list, listHint).get().stream().map(this::str).toList());
    }

    @Test
    void swapsElementsInsideSequenceAndMaps() throws Exception {
        String list = key("swap_internal_list");
        KeyHintData listHint = client.createList(list, List.of(v("a"), v("b"), v("c"))).get();
        assertTrue(client.swap(MoveEndpoint.at(bytes(list), listHint, 0),
                MoveEndpoint.atTail(bytes(list), listHint)).get().isSuccess());
        assertEquals(List.of("c", "b", "a"), client.getList(list, listHint).get().stream().map(this::str).toList());

        String map = key("swap_internal_map");
        KeyHintData mapHint = client.createMap(map, java.util.Map.of(p("a"), v("left"), p("b"), v("right"))).get();
        assertTrue(client.swap(MoveEndpoint.keyed(bytes(map), mapHint, bytes("a")),
                MoveEndpoint.keyed(bytes(map), mapHint, bytes("b"))).get().isSuccess());
        assertEquals("right", str(client.getInContainer(map, mapHint, bytes("a")).get()));
        assertEquals("left", str(client.getInContainer(map, mapHint, bytes("b")).get()));
    }

    @Test
    void orderedMapKeepsWeightsWhenValuesSwap() throws Exception {
        String first = key("swap_ordered_first");
        String second = key("swap_ordered_second");
        KeyHintData firstHint = client.createOrderedMap(first,
                java.util.Map.of(op(5L, bytes("first")), v("left"))).get();
        KeyHintData secondHint = client.createOrderedMap(second, samePartition(firstHint),
                java.util.Map.of(op(11L, bytes("second")), v("right"))).get();

        assertTrue(client.swap(MoveEndpoint.ordered(bytes(first), firstHint, op(5L, bytes("first"))),
                MoveEndpoint.ordered(bytes(second), secondHint, op(11L, bytes("second")))).get().isSuccess());

        assertEquals("right", str(client.getInContainer(first, firstHint, bytes("first")).get()));
        assertEquals("left", str(client.getInContainer(second, secondHint, bytes("second")).get()));
        assertEquals(5L, client.getOrderedMap(first, firstHint).get().keySet().iterator().next().getOrder());
        assertEquals(11L, client.getOrderedMap(second, secondHint).get().keySet().iterator().next().getOrder());
    }

    @Test
    void ttlStaysWithTopLevelAddresses() throws Exception {
        String first = key("swap_ttl_first");
        String second = key("swap_ttl_second");
        KeyHintData firstHint = client.create(first, null, v("left"), Duration.ofMinutes(2), 0, TIMEOUT).get();
        KeyHintData secondHint = client.create(second, samePartition(firstHint), v("right"),
                Duration.ofMinutes(3), 0, TIMEOUT).get();

        assertTrue(client.swap(MoveEndpoint.scalar(bytes(first), firstHint),
                MoveEndpoint.scalar(bytes(second), secondHint)).get().isSuccess());

        long firstTtl = client.getTtl(first, firstHint).get();
        long secondTtl = client.getTtl(second, secondHint).get();
        assertTrue(firstTtl > 0 && firstTtl <= Duration.ofMinutes(2).toMillis());
        assertTrue(secondTtl > 0 && secondTtl <= Duration.ofMinutes(3).toMillis());
        assertEquals("right", str(client.get(first, firstHint).get()));
        assertEquals("left", str(client.get(second, secondHint).get()));
    }

    @Test
    void crossPartitionSwapIsOptIn() throws Exception {
        String first = key("swap_partition_first");
        KeyHintData firstHint = client.create(first, v("left")).get();
        KeyHintData secondPlacement = KeyHintData.of(null, firstHint.getWeek_hash() + 1);
        String second = key("swap_partition_second");
        KeyHintData secondHint = client.create(second, secondPlacement, v("right")).get();

        MoveResult rejected = client.swap(MoveEndpoint.scalar(bytes(first), firstHint),
                MoveEndpoint.scalar(bytes(second), secondHint), false, 0, TIMEOUT).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_DIFFERENT_PARTITIONS, rejected.getStatus());
        assertEquals("left", str(client.get(first, firstHint).get()));
        assertEquals("right", str(client.get(second, secondHint).get()));

        MoveResult accepted = client.swap(MoveEndpoint.scalar(bytes(first), firstHint),
                MoveEndpoint.scalar(bytes(second), secondHint), true, 0, TIMEOUT).get();
        assertTrue(accepted.isSuccess(), accepted.getMessage());
        assertEquals("right", str(client.get(first, firstHint).get()));
        assertEquals("left", str(client.get(second, secondHint).get()));
    }
}
