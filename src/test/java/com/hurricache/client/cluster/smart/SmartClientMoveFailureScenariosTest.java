package com.hurricache.client.cluster.smart;

import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.Mode;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SmartClientMoveFailureScenariosTest extends ClusterMoveTestSupport {
    @Test
    void selfMoveIsRejectedForAllContainerForms() throws Exception {
        String scalar = key("move_cluster_self_scalar");
        KeyHintData scalarHint = client.setMode(Mode.MASTER).create(scalar, v("value")).get();
        awaitReplicated(scalar, scalarHint);
        MoveResult scalarResult = move(MoveEndpoint.scalar(bytes(scalar), scalarHint),
                MoveEndpoint.scalar(bytes(scalar), scalarHint)).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, scalarResult.getStatus());
        assertEquals("value", str(client.setMode(Mode.MASTER).get(scalar, scalarHint).get()));

        String list = key("move_cluster_self_list");
        KeyHintData listHint = client.setMode(Mode.MASTER)
                .createList(list, List.of(v("a"), v("b"), v("c"))).get();
        awaitReplicated(list, listHint);
        MoveResult listResult = move(MoveEndpoint.at(bytes(list), listHint, 0),
                MoveEndpoint.at(bytes(list), listHint, 2)).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, listResult.getStatus());
        assertEquals(List.of("a", "b", "c"), client.setMode(Mode.MASTER)
                .getList(list, listHint).get().stream().map(this::str).toList());

        String map = key("move_cluster_self_map");
        KeyHintData mapHint = client.setMode(Mode.MASTER)
                .createMap(map, java.util.Map.of(p("old"), v("value"))).get();
        awaitReplicated(map, mapHint);
        MoveResult mapResult = move(MoveEndpoint.keyed(bytes(map), mapHint, bytes("old")),
                MoveEndpoint.keyed(bytes(map), mapHint, bytes("new"))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, mapResult.getStatus());
        assertEquals("value", str(client.setMode(Mode.MASTER)
                .getInContainer(map, mapHint, bytes("old")).get()));

        String ordered = key("move_cluster_self_ordered");
        KeyHintData orderedHint = client.setMode(Mode.MASTER)
                .createOrderedSet(ordered, List.of(ov(bytes("value"), 7L))).get();
        awaitReplicated(ordered, orderedHint);
        MoveResult orderedResult = move(MoveEndpoint.ordered(bytes(ordered), orderedHint, op(bytes("value"), 7L)),
                MoveEndpoint.ordered(bytes(ordered), orderedHint, op(new byte[0], 9L))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, orderedResult.getStatus());
        assertEquals(7L, client.setMode(Mode.MASTER)
                .getOrderedSet(ordered, orderedHint).get().getFirst().getOrder());
    }

    @Test
    void invalidSelectorsAreRejectedWithoutMutation() throws Exception {
        String scalar = key("move_cluster_invalid_scalar");
        KeyHintData scalarHint = client.setMode(Mode.MASTER).create(scalar, v("value")).get();
        awaitReplicated(scalar, scalarHint);
        MoveResult scalarWithSelector = move(MoveEndpoint.at(bytes(scalar), scalarHint, 0),
                MoveEndpoint.scalar(bytes(key("move_cluster_invalid_scalar_destination")),
                        samePartition(scalarHint))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, scalarWithSelector.getStatus());
        assertTrue(client.setMode(Mode.MASTER).containsKey(scalar, scalarHint).get());

        String queue = key("move_cluster_invalid_queue");
        KeyHintData queueHint = client.setMode(Mode.MASTER).createQueue(queue, List.of(v("value"))).get();
        awaitReplicated(queue, queueHint);
        MoveResult containerWithoutSelector = move(MoveEndpoint.scalar(bytes(queue), queueHint),
                MoveEndpoint.scalar(bytes(key("move_cluster_invalid_queue_destination")),
                        samePartition(queueHint))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, containerWithoutSelector.getStatus());
        assertEquals(1, client.setMode(Mode.MASTER).getSize(queue, queueHint).get());

        String source = key("move_cluster_invalid_target_source");
        KeyHintData sourceHint = client.setMode(Mode.MASTER).create(source, v("value")).get();
        String scalarDestination = key("move_cluster_invalid_scalar_target");
        KeyHintData scalarDestinationHint = client.setMode(Mode.MASTER)
                .create(scalarDestination, samePartition(sourceHint), v("occupied")).get();
        awaitReplicated(source, sourceHint);
        awaitReplicated(scalarDestination, scalarDestinationHint);
        MoveResult scalarDestinationWithSelector = move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.at(bytes(scalarDestination), scalarDestinationHint, 0)).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE,
                scalarDestinationWithSelector.getStatus());
        assertTrue(client.setMode(Mode.MASTER).containsKey(source, sourceHint).get());

        String list = key("move_cluster_invalid_list_target");
        KeyHintData listHint = client.setMode(Mode.MASTER)
                .createList(list, samePartition(sourceHint), List.of()).get();
        MoveResult wrongListSelector = move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.keyed(bytes(list), listHint, bytes("field"))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, wrongListSelector.getStatus());
        assertTrue(client.setMode(Mode.MASTER).containsKey(source, sourceHint).get());

        String set = key("move_cluster_invalid_set_target");
        KeyHintData setHint = client.setMode(Mode.MASTER)
                .createSet(set, samePartition(sourceHint), List.of()).get();
        MoveResult wrongSetSelector = move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.at(bytes(set), setHint, 0)).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, wrongSetSelector.getStatus());
        assertTrue(client.setMode(Mode.MASTER).containsKey(source, sourceHint).get());
    }

    @Test
    void missingSourceElementsReturnSrcNotFound() throws Exception {
        String list = key("move_cluster_missing_list_element");
        KeyHintData listHint = client.setMode(Mode.MASTER).createList(list, List.of(v("only"))).get();
        awaitReplicated(list, listHint);
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_SRC_NOT_FOUND,
                move(MoveEndpoint.at(bytes(list), listHint, 9),
                        MoveEndpoint.scalar(bytes(key("move_cluster_missing_list_output")),
                                samePartition(listHint))).get().getStatus());
        assertEquals(1, client.setMode(Mode.MASTER).getSize(list, listHint).get());

        String map = key("move_cluster_missing_map_element");
        KeyHintData mapHint = client.setMode(Mode.MASTER)
                .createMap(map, java.util.Map.of(p("present"), v("value"))).get();
        awaitReplicated(map, mapHint);
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_SRC_NOT_FOUND,
                move(MoveEndpoint.keyed(bytes(map), mapHint, bytes("absent")),
                        MoveEndpoint.scalar(bytes(key("move_cluster_missing_map_output")),
                                samePartition(mapHint))).get().getStatus());
        assertEquals(1, client.setMode(Mode.MASTER).getSize(map, mapHint).get());

        String ordered = key("move_cluster_missing_ordered_element");
        KeyHintData orderedHint = client.setMode(Mode.MASTER)
                .createOrderedSet(ordered, List.of(ov(bytes("value"), 7L))).get();
        awaitReplicated(ordered, orderedHint);
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_SRC_NOT_FOUND,
                move(MoveEndpoint.ordered(bytes(ordered), orderedHint, op(new byte[0], 8L)),
                        MoveEndpoint.scalar(bytes(key("move_cluster_missing_ordered_output")),
                                samePartition(orderedHint))).get().getStatus());
        assertEquals(1, client.setMode(Mode.MASTER).getSize(ordered, orderedHint).get());
    }

    @Test
    void occupiedKeyedDestinationsDoNotConsumeSource() throws Exception {
        assertMapConflict(false);
        assertMapConflict(true);
        assertOrderedSetConflict();
    }

    private void assertMapConflict(boolean ordered) throws Exception {
        String source = key("move_cluster_map_conflict_source_" + ordered);
        String destination = key("move_cluster_map_conflict_destination_" + ordered);
        KeyHintData sourceHint = client.setMode(Mode.MASTER).create(source, v("value")).get();
        KeyHintData placement = samePartition(sourceHint);
        KeyHintData destinationHint;
        MoveEndpoint target;
        if (ordered) {
            destinationHint = client.setMode(Mode.MASTER).createOrderedMap(destination, placement,
                    java.util.Map.of(op(5L, bytes("field")), v("old"))).get();
            target = MoveEndpoint.ordered(bytes(destination), destinationHint, op(5L, bytes("field")));
        } else {
            destinationHint = client.setMode(Mode.MASTER).createMap(destination, placement,
                    java.util.Map.of(p("field"), v("old"))).get();
            target = MoveEndpoint.keyed(bytes(destination), destinationHint, bytes("field"));
        }
        awaitReplicated(source, sourceHint);
        awaitReplicated(destination, destinationHint);

        MoveResult result = move(MoveEndpoint.scalar(bytes(source), sourceHint), target).get();

        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_DST_ALREADY_EXIST, result.getStatus());
        assertTrue(client.setMode(Mode.MASTER).containsKey(source, sourceHint).get());
        assertEquals("old", str(client.setMode(Mode.MASTER)
                .getInContainer(destination, destinationHint, bytes("field")).get()));
    }

    private void assertOrderedSetConflict() throws Exception {
        String source = key("move_cluster_ordered_conflict_source");
        String destination = key("move_cluster_ordered_conflict_destination");
        KeyHintData sourceHint = client.setMode(Mode.MASTER).create(source, v("value")).get();
        KeyHintData destinationHint = client.setMode(Mode.MASTER).createOrderedSet(destination,
                samePartition(sourceHint), List.of(ov(bytes("value"), 5L))).get();
        awaitReplicated(source, sourceHint);
        awaitReplicated(destination, destinationHint);

        MoveResult result = move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.ordered(bytes(destination), destinationHint, op(new byte[0], 5L))).get();

        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_DST_ALREADY_EXIST, result.getStatus());
        assertTrue(client.setMode(Mode.MASTER).containsKey(source, sourceHint).get());
        assertEquals(1, client.setMode(Mode.MASTER).getSize(destination, destinationHint).get());
    }

    @Test
    void expiredKeysFollowSourceAndDestinationRules() throws Exception {
        String expiredSource = key("move_cluster_expired_source");
        KeyHintData expiredSourceHint = client.setMode(Mode.MASTER)
                .create(expiredSource, null, v("value"), Duration.ofMillis(50), 0, TIMEOUT).get();
        Thread.sleep(150);
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_SRC_NOT_FOUND,
                move(MoveEndpoint.scalar(bytes(expiredSource), expiredSourceHint),
                        MoveEndpoint.scalar(bytes(key("move_cluster_expired_source_output")),
                                samePartition(expiredSourceHint))).get().getStatus());

        String source = key("move_cluster_expired_target_source");
        KeyHintData sourceHint = client.setMode(Mode.MASTER).create(source, v("value")).get();
        String expiredContainer = key("move_cluster_expired_container");
        KeyHintData expiredContainerHint = client.setMode(Mode.MASTER).createList(bytes(expiredContainer),
                samePartition(sourceHint), List.of(), Duration.ofMillis(50), 0, TIMEOUT).get();
        Thread.sleep(150);
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_DST_NOT_FOUND,
                move(MoveEndpoint.scalar(bytes(source), sourceHint),
                        MoveEndpoint.at(bytes(expiredContainer), expiredContainerHint, 0)).get().getStatus());
        assertTrue(client.setMode(Mode.MASTER).containsKey(source, sourceHint).get());

        String expiredScalar = key("move_cluster_expired_scalar_target");
        KeyHintData expiredScalarHint = client.setMode(Mode.MASTER).create(bytes(expiredScalar),
                samePartition(sourceHint), v("old"), Duration.ofMillis(50), 0, TIMEOUT).get();
        Thread.sleep(150);
        MoveResult replaced = move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.scalar(bytes(expiredScalar), expiredScalarHint)).get();
        assertTrue(replaced.isSuccess(), replaced.getMessage());
        assertEquals("value", str(client.setMode(Mode.MASTER).get(expiredScalar, replaced.getHint()).get()));
        waitForCondition(() -> "value".equals(str(client.setMode(Mode.BACKUP)
                        .get(expiredScalar, replaced.getHint()).get())),
                REPLICATION_TIMEOUT, Duration.ofMillis(20));
    }

    @Test
    void existingScalarDestinationDoesNotConsumeSource() throws Exception {
        String source = key("move_cluster_conflict_source");
        String destination = key("move_cluster_conflict_destination");
        KeyHintData sourceHint = client.setMode(Mode.MASTER).create(source, v("source")).get();
        KeyHintData destinationHint = client.setMode(Mode.MASTER)
                .create(destination, samePartition(sourceHint), v("destination")).get();
        awaitReplicated(source, sourceHint);
        awaitReplicated(destination, destinationHint);

        MoveResult result = move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.scalar(bytes(destination), destinationHint)).get();

        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_DST_ALREADY_EXIST, result.getStatus());
        assertEquals("source", str(client.setMode(Mode.MASTER).get(source, sourceHint).get()));
        assertEquals("destination", str(client.setMode(Mode.MASTER).get(destination, destinationHint).get()));
    }

    @Test
    void missingKeysHaveDistinctStatuses() throws Exception {
        KeyHintData missingSourceHint = KeyHintData.of(999999, 1);
        MoveResult missingSource = move(
                MoveEndpoint.scalar(bytes(key("move_cluster_missing_source")), missingSourceHint),
                MoveEndpoint.scalar(bytes(key("move_cluster_missing_destination")),
                        samePartition(missingSourceHint))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_SRC_NOT_FOUND, missingSource.getStatus());

        String source = key("move_cluster_existing_source");
        KeyHintData sourceHint = client.setMode(Mode.MASTER).create(source, v("value")).get();
        awaitReplicated(source, sourceHint);
        MoveResult missingDestination = move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.at(bytes(key("move_cluster_missing_list")), samePartition(sourceHint), 0)).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_DST_NOT_FOUND, missingDestination.getStatus());
        assertTrue(client.setMode(Mode.MASTER).containsKey(source, sourceHint).get());
    }

    @Test
    void ttlSurvivesScalarMoveAndReplication() throws Exception {
        String source = key("move_cluster_ttl_source");
        String destination = key("move_cluster_ttl_destination");
        KeyHintData sourceHint = client.setMode(Mode.MASTER)
                .create(source, null, v("value"), Duration.ofMinutes(2), 0, TIMEOUT).get();
        awaitReplicated(source, sourceHint);
        assertTrue(client.setMode(Mode.MASTER).getTtl(source, sourceHint).get() > 0);

        MoveResult result = move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.scalar(bytes(destination), samePartition(sourceHint))).get();

        assertTrue(result.isSuccess(), result.getMessage());
        Long ttl = client.setMode(Mode.MASTER).getTtl(destination, result.getHint()).get();
        assertNotNull(ttl);
        assertTrue(ttl > 0 && ttl <= Duration.ofMinutes(2).toMillis(), "ttl=" + ttl);
        waitForCondition(() -> "value".equals(str(client.setMode(Mode.BACKUP)
                        .get(destination, result.getHint()).get())),
                REPLICATION_TIMEOUT, Duration.ofMillis(20));
        Long backupTtl = client.setMode(Mode.BACKUP).getTtl(destination, result.getHint()).get();
        assertNotNull(backupTtl);
        assertTrue(backupTtl > 0 && backupTtl <= Duration.ofMinutes(2).toMillis(), "backupTtl=" + backupTtl);
    }

    @Test
    void setSourceIsRejectedWithoutMutation() throws Exception {
        String set = key("move_cluster_set_source");
        KeyHintData setHint = client.setMode(Mode.MASTER).createSet(set, List.of(v("value"))).get();
        awaitReplicated(set, setHint);

        MoveResult result = move(MoveEndpoint.keyed(bytes(set), setHint, bytes("value")),
                MoveEndpoint.scalar(bytes(key("move_cluster_set_output")), samePartition(setHint))).get();

        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, result.getStatus());
        assertEquals(1, client.setMode(Mode.MASTER).getSize(set, setHint).get());
    }
}
