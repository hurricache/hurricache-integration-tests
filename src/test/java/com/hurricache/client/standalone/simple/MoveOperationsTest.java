package com.hurricache.client.standalone.simple;

import com.hurricache.TestBase;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;
import com.hurricache.client.intf.OrderedVariant;
import com.hurricache.client.intf.Variant;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class MoveOperationsTest extends TestBase {
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private String key(String prefix) {
        return prefix + "_" + UUID.randomUUID();
    }

    private CompletableFuture<MoveResult> move(MoveEndpoint source, MoveEndpoint destination) {
        return client.move(source, destination, true, false, 0, TIMEOUT);
    }

    private CompletableFuture<MoveResult> move(MoveEndpoint source, MoveEndpoint destination, boolean returnValue) {
        return client.move(source, destination, true, returnValue, 0, TIMEOUT);
    }

    @Test
    void scalarToScalarMovesValueAndReturnsIt() throws Exception {
        String source = key("move_scalar_source");
        String destination = key("move_scalar_destination");
        client.create(source, v("payload")).get();

        MoveResult result = move(MoveEndpoint.scalar(source), MoveEndpoint.scalar(destination), true).get();

        assertTrue(result.isSuccess(), result.getMessage());
        assertEquals("payload", str(result.getValue()));
        assertFalse(client.containsKey(source).get());
        assertEquals("payload", str(client.get(destination).get()));
    }

    @Test
    void queueHeadMovesDirectlyToListPosition() throws Exception {
        String queue = key("move_queue");
        String list = key("move_list");
        client.createQueue(queue, List.of(v("job-1"), v("job-2"))).get();
        client.createList(list, List.of(v("running"), v("done"))).get();

        MoveResult result = move(MoveEndpoint.at(queue, 0), MoveEndpoint.at(list, 1), true).get();

        assertTrue(result.isSuccess(), result.getMessage());
        assertEquals("job-1", str(result.getValue()));
        assertEquals(1, client.getSize(queue).get());
        assertEquals(List.of("running", "job-1", "done"),
                     client.getList(list).get().stream().map(this::str).toList());
    }

    @Test
    void scalarMovesIntoListAtRequestedPosition() throws Exception {
        String source = key("move_job");
        String list = key("move_processing");
        client.create(source, v("job")).get();
        client.createList(list, List.of(v("first"), v("last"))).get();

        assertTrue(move(MoveEndpoint.scalar(source), MoveEndpoint.at(list, 1)).get().isSuccess());

        assertFalse(client.containsKey(source).get());
        assertEquals(List.of("first", "job", "last"),
                     client.getList(list).get().stream().map(this::str).toList());
    }

    @Test
    void mapEntryMovesToScalarAndBackWithAnotherKey() throws Exception {
        String map = key("move_map");
        String scalar = key("move_map_value");
        client.createMap(map, java.util.Map.of(p("pending"), v("job"))).get();

        MoveResult result = move(MoveEndpoint.keyed(map, "pending"), MoveEndpoint.scalar(scalar), true).get();
        assertTrue(result.isSuccess(), result.getMessage());
        assertEquals("job", str(result.getValue()));
        assertEquals(0, client.getSize(map).get());

        assertTrue(move(MoveEndpoint.scalar(scalar), MoveEndpoint.keyed(map, "running")).get().isSuccess());
        assertEquals("job", str(client.getInContainer(map, bytes("running")).get()));
        assertFalse(client.containsKey(scalar).get());
    }

    @Test
    void orderedSetElementMovesToScalarAndBackWithNewWeight() throws Exception {
        String ordered = key("move_ordered_set");
        String scalar = key("move_ordered_value");
        client.createOrderedSet(ordered, List.of(ov(bytes("job"), 7L))).get();

        MoveResult result = move(MoveEndpoint.ordered(ordered, op(new byte[0], 7L)),
                                        MoveEndpoint.scalar(scalar), true).get();
        assertTrue(result.isSuccess(), result.getMessage());
        assertEquals("job", str(result.getValue()));
        assertEquals(0, client.getSize(ordered).get());

        assertTrue(move(MoveEndpoint.scalar(scalar),
                               MoveEndpoint.ordered(ordered, op(new byte[0], 11L))).get().isSuccess());
        List<OrderedVariant> values = client.getOrderedSet(ordered).get();
        assertEquals(1, values.size());
        assertEquals(11L, values.getFirst().getOrder());
        assertEquals("job", new String(values.getFirst().bytesValue()));
    }

    @Test
    void orderedMapEntryMovesToScalarAndBack() throws Exception {
        String map = key("move_ordered_map");
        String scalar = key("move_ordered_map_value");
        client.createOrderedMap(map, java.util.Map.of(op(5L, bytes("job")), v("payload"))).get();

        MoveResult result = move(MoveEndpoint.ordered(map, op(5L, bytes("job"))),
                                        MoveEndpoint.scalar(scalar), true).get();
        assertTrue(result.isSuccess(), result.getMessage());
        assertEquals("payload", str(result.getValue()));

        assertTrue(move(MoveEndpoint.scalar(scalar),
                               MoveEndpoint.ordered(map, op(9L, bytes("current")))).get().isSuccess());
        assertEquals("payload", str(client.getInContainer(map, bytes("current")).get()));
    }

    @Test
    void setIsDestinationOnlyAndRejectsDuplicatesAtomically() throws Exception {
        String source = key("move_set_source");
        String set = key("move_set_destination");
        client.create(source, v("job")).get();
        client.createSet(set, List.of()).get();

        assertTrue(move(MoveEndpoint.scalar(source), MoveEndpoint.setDestination(set)).get().isSuccess());
        assertTrue(client.getSet(set).get().stream().map(this::str).toList().contains("job"));

        String duplicate = key("move_set_duplicate");
        client.create(duplicate, v("job")).get();
        MoveResult conflict = move(MoveEndpoint.scalar(duplicate), MoveEndpoint.setDestination(set)).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_DST_ALREADY_EXIST, conflict.getStatus());
        assertTrue(client.containsKey(duplicate).get());

        MoveResult forbidden = move(MoveEndpoint.keyed(set, "job"), MoveEndpoint.scalar(key("move_set_out"))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, forbidden.getStatus());
        assertEquals(1, client.getSize(set).get());
    }

    @Test
    void existingScalarDestinationDoesNotConsumeSource() throws Exception {
        String source = key("move_conflict_source");
        String destination = key("move_conflict_destination");
        client.create(source, v("source")).get();
        client.create(destination, v("destination")).get();

        MoveResult result = move(MoveEndpoint.scalar(source), MoveEndpoint.scalar(destination)).get();

        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_DST_ALREADY_EXIST, result.getStatus());
        assertEquals("source", str(client.get(source).get()));
        assertEquals("destination", str(client.get(destination).get()));
    }

    @Test
    void selfMoveIsRejectedWithoutChangingContainer() throws Exception {
        String list = key("move_same_list");
        client.createList(list, List.of(v("a"), v("b"), v("c"))).get();

        MoveResult result = move(MoveEndpoint.at(list, 0), MoveEndpoint.at(list, 2)).get();

        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, result.getStatus());
        assertEquals(List.of("a", "b", "c"), client.getList(list).get().stream().map(this::str).toList());
    }

    @Test
    void missingKeysHaveDistinctStatuses() throws Exception {
        MoveResult missingSource = move(MoveEndpoint.scalar(key("move_missing_source")),
                                               MoveEndpoint.scalar(key("move_missing_destination"))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_SRC_NOT_FOUND, missingSource.getStatus());

        String source = key("move_existing_source");
        client.create(source, v("job")).get();
        MoveResult missingDestination = move(MoveEndpoint.scalar(source),
                                                    MoveEndpoint.at(key("move_missing_list"), 0)).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_DST_NOT_FOUND, missingDestination.getStatus());
        assertTrue(client.containsKey(source).get());
    }

    @Test
    void ttlSurvivesScalarMove() throws Exception {
        String source = key("move_ttl_source");
        String destination = key("move_ttl_destination");
        client.create(source, null, v("job"), Duration.ofMinutes(2), 0, TIMEOUT).get();
        assertTrue(client.getTtl(source).get() > 0);

        assertTrue(move(MoveEndpoint.scalar(source), MoveEndpoint.scalar(destination)).get().isSuccess());

        Long ttl = client.getTtl(destination).get();
        assertNotNull(ttl);
        assertTrue(ttl > 0 && ttl <= Duration.ofMinutes(2).toMillis(), "ttl=" + ttl);
    }

    @Test
    void concurrentQueueHandoffsHaveNoDuplicatesOrLoss() throws Exception {
        String queue = key("move_concurrent_queue");
        int jobCount = 64;
        List<Variant> jobs = new ArrayList<>();
        for (int i = 0; i < jobCount; ++i) jobs.add(v("job-" + i));
        client.createQueue(queue, jobs).get();
        List<String> claimed = Collections.synchronizedList(new ArrayList<>());
        List<CompletableFuture<Void>> workers = new ArrayList<>();

        for (int worker = 0; worker < 4; ++worker) {
            final String current = queue + ":current:" + worker;
            workers.add(CompletableFuture.runAsync(() -> {
                while (true) {
                    MoveResult result = move(MoveEndpoint.at(queue, 0), MoveEndpoint.scalar(current), true).join();
                    if (result.getStatus() == com.hurricache.grpc.ExchangeResult.MOVE_SRC_NOT_FOUND) return;
                    if (!result.isSuccess()) throw new IllegalStateException(result.getMessage());
                    claimed.add(str(result.getValue()));
                    client.remove(current).join();
                }
            }));
        }
        CompletableFuture.allOf(workers.toArray(new CompletableFuture[0])).get();

        Collections.sort(claimed);
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < jobCount; ++i) expected.add("job-" + i);
        Collections.sort(expected);
        assertEquals(expected, claimed);
        assertEquals(0, client.getSize(queue).get());
    }

    @Test
    void crossPartitionMoveIsOptIn() throws Exception {
        String source = key("move_partition_source");
        KeyHintData sourceHint = client.create(source, v("job")).get();

        String destination = key("move_partition_destination");
        KeyHintData destinationHint = KeyHintData.of(null, sourceHint.getWeek_hash() + 1);
        MoveEndpoint destinationEndpoint = MoveEndpoint.scalar(bytes(destination), destinationHint);

        MoveResult rejected = client.move(MoveEndpoint.scalar(source), destinationEndpoint,
                                          false, false, 0, TIMEOUT).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_DIFFERENT_PARTITIONS, rejected.getStatus());
        assertTrue(client.containsKey(source).get());

        MoveResult accepted = client.move(MoveEndpoint.scalar(source), destinationEndpoint,
                                          true, true, 0, TIMEOUT).get();
        assertTrue(accepted.isSuccess(), accepted.getMessage());
        assertEquals("job", str(accepted.getValue()));
        assertEquals(destinationHint.getWeek_hash(), accepted.getHint().getWeek_hash());
        assertTrue(accepted.getHint().hasStrongHash());
        assertFalse(client.containsKey(source).get());
        assertEquals("job", str(client.get(destination, accepted.getHint()).get()));
    }
}
