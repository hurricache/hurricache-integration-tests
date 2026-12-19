package com.hurricache.client.standalone.simple;

import com.hurricache.TestBase;
import com.hurricache.client.KeyValueUtils;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;
import com.hurricache.grpc.HurriCacheGrpcServiceGrpc;
import com.hurricache.grpc.ExchangeRequest;
import com.hurricache.grpc.MoveResponse;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.ManagedChannel;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class MoveFailureScenariosTest extends TestBase {
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private String key(String prefix) {
        return prefix + "_" + UUID.randomUUID();
    }

    private CompletableFuture<MoveResult> move(MoveEndpoint source, MoveEndpoint destination) {
        return client.move(source, destination, true, false, 0, TIMEOUT);
    }

    @Test
    void selfMoveIsRejectedForScalarAndKeyedContainers() throws Exception {
        String scalar = key("move_self_scalar");
        client.create(scalar, v("value")).get();
        MoveResult scalarResult = move(MoveEndpoint.scalar(scalar), MoveEndpoint.scalar(scalar)).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, scalarResult.getStatus());
        assertEquals("value", str(client.get(scalar).get()));

        String map = key("move_self_map");
        client.createMap(map, java.util.Map.of(p("old"), v("value"))).get();
        MoveResult mapResult = move(MoveEndpoint.keyed(map, "old"), MoveEndpoint.keyed(map, "new")).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, mapResult.getStatus());
        assertEquals("value", str(client.getInContainer(map, bytes("old")).get()));

        String ordered = key("move_self_ordered");
        client.createOrderedSet(ordered, List.of(ov(bytes("value"), 7L))).get();
        MoveResult orderedResult = move(MoveEndpoint.ordered(ordered, op(bytes("value"), 7L)),
                MoveEndpoint.ordered(ordered, op(new byte[0], 9L))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, orderedResult.getStatus());
        assertEquals(7L, client.getOrderedSet(ordered).get().getFirst().getOrder());
    }

    @Test
    void invalidSelectorsAreRejectedWithoutMutation() throws Exception {
        String scalar = key("move_invalid_scalar");
        client.create(scalar, v("value")).get();
        MoveResult scalarWithSelector = move(MoveEndpoint.at(scalar, 0),
                MoveEndpoint.scalar(key("move_invalid_scalar_destination"))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, scalarWithSelector.getStatus());
        assertTrue(client.containsKey(scalar).get());

        String queue = key("move_invalid_queue");
        client.createQueue(queue, List.of(v("value"))).get();
        MoveResult containerWithoutSelector = move(MoveEndpoint.scalar(queue),
                MoveEndpoint.scalar(key("move_invalid_queue_destination"))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, containerWithoutSelector.getStatus());
        assertEquals(1, client.getSize(queue).get());

        String scalarDestination = key("move_invalid_scalar_target");
        client.create(scalarDestination, v("occupied")).get();
        String source = key("move_invalid_target_source");
        client.create(source, v("value")).get();
        MoveResult scalarDestinationWithSelector = move(MoveEndpoint.scalar(source),
                MoveEndpoint.at(scalarDestination, 0)).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, scalarDestinationWithSelector.getStatus());
        assertTrue(client.containsKey(source).get());

        String list = key("move_invalid_list_target");
        client.createList(list, List.of()).get();
        MoveResult wrongListSelector = move(MoveEndpoint.scalar(source), MoveEndpoint.keyed(list, "field")).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, wrongListSelector.getStatus());
        assertTrue(client.containsKey(source).get());

        String set = key("move_invalid_set_target");
        client.createSet(set, List.of()).get();
        MoveResult wrongSetSelector = move(MoveEndpoint.scalar(source), MoveEndpoint.at(set, 0)).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, wrongSetSelector.getStatus());
        assertTrue(client.containsKey(source).get());
    }

    @Test
    void missingSourceElementsReturnSrcNotFound() throws Exception {
        String list = key("move_missing_list_element");
        client.createList(list, List.of(v("only"))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_SRC_NOT_FOUND,
                move(MoveEndpoint.at(list, 9), MoveEndpoint.scalar(key("move_missing_list_output"))).get().getStatus());
        assertEquals(1, client.getSize(list).get());

        String map = key("move_missing_map_element");
        client.createMap(map, java.util.Map.of(p("present"), v("value"))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_SRC_NOT_FOUND,
                move(MoveEndpoint.keyed(map, "absent"), MoveEndpoint.scalar(key("move_missing_map_output"))).get().getStatus());
        assertEquals(1, client.getSize(map).get());

        String ordered = key("move_missing_ordered_element");
        client.createOrderedSet(ordered, List.of(ov(bytes("value"), 7L))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_SRC_NOT_FOUND,
                move(MoveEndpoint.ordered(ordered, op(new byte[0], 8L)),
                        MoveEndpoint.scalar(key("move_missing_ordered_output"))).get().getStatus());
        assertEquals(1, client.getSize(ordered).get());
    }

    @Test
    void occupiedKeyedDestinationsDoNotConsumeSource() throws Exception {
        assertMapConflict(false);
        assertMapConflict(true);
        assertOrderedSetConflict();
    }

    private void assertMapConflict(boolean ordered) throws Exception {
        String source = key("move_map_conflict_source_" + ordered);
        String destination = key("move_map_conflict_destination_" + ordered);
        client.create(source, v("value")).get();
        if (ordered) {
            client.createOrderedMap(destination, java.util.Map.of(op(5L, bytes("field")), v("old"))).get();
        } else {
            client.createMap(destination, java.util.Map.of(p("field"), v("old"))).get();
        }
        MoveEndpoint target = ordered ? MoveEndpoint.ordered(destination, op(5L, bytes("field")))
                                      : MoveEndpoint.keyed(destination, "field");

        MoveResult result = move(MoveEndpoint.scalar(source), target).get();

        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_DST_ALREADY_EXIST, result.getStatus());
        assertTrue(client.containsKey(source).get());
        assertEquals("old", str(client.getInContainer(destination, bytes("field")).get()));
    }

    private void assertOrderedSetConflict() throws Exception {
        String source = key("move_ordered_conflict_source");
        String destination = key("move_ordered_conflict_destination");
        client.create(source, v("value")).get();
        client.createOrderedSet(destination, List.of(ov(bytes("value"), 5L))).get();

        MoveResult result = move(MoveEndpoint.scalar(source),
                MoveEndpoint.ordered(destination, op(new byte[0], 5L))).get();

        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_DST_ALREADY_EXIST, result.getStatus());
        assertTrue(client.containsKey(source).get());
        assertEquals(1, client.getSize(destination).get());
    }

    @Test
    void expiredKeysFollowSourceAndDestinationRules() throws Exception {
        String expiredSource = key("move_expired_source");
        client.create(expiredSource, null, v("value"), Duration.ofMillis(1), 0, TIMEOUT).get();
        Thread.sleep(20);
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_SRC_NOT_FOUND,
                move(MoveEndpoint.scalar(expiredSource), MoveEndpoint.scalar(key("move_expired_source_output"))).get().getStatus());

        String source = key("move_expired_target_source");
        String expiredContainer = key("move_expired_container");
        client.create(source, v("value")).get();
        client.createList(bytes(expiredContainer), List.of(), Duration.ofMillis(1)).get();
        Thread.sleep(20);
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_DST_NOT_FOUND,
                move(MoveEndpoint.scalar(source), MoveEndpoint.at(expiredContainer, 0)).get().getStatus());
        assertTrue(client.containsKey(source).get());

        String expiredScalar = key("move_expired_scalar_target");
        client.create(expiredScalar, null, v("old"), Duration.ofMillis(1), 0, TIMEOUT).get();
        Thread.sleep(20);
        MoveResult replaced = move(MoveEndpoint.scalar(source), MoveEndpoint.scalar(expiredScalar)).get();
        assertTrue(replaced.isSuccess(), replaced.getMessage());
        assertEquals("value", str(client.get(expiredScalar).get()));
    }

    @Test
    void malformedRequestsAndDifferentTenantsAreRejected() throws Exception {
        ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", 40000).usePlaintext().build();
        try {
            var stub = HurriCacheGrpcServiceGrpc.newFutureStub(channel);
            ExecutionException missingSource = assertThrows(ExecutionException.class,
                    () -> stub.moveData(ExchangeRequest.newBuilder().build()).get());
            assertEquals(Status.Code.DATA_LOSS,
                    assertInstanceOf(StatusRuntimeException.class, missingSource.getCause()).getStatus().getCode());

            String source = key("move_malformed_source");
            client.create(source, v("value")).get();
            var sourceKey = KeyValueUtils.buildKey(bytes(source), null, 0, 1024);
            ExecutionException missingDestination = assertThrows(ExecutionException.class,
                    () -> stub.moveData(ExchangeRequest.newBuilder().setSrcKey(sourceKey).build()).get());
            assertEquals(Status.Code.DATA_LOSS,
                    assertInstanceOf(StatusRuntimeException.class, missingDestination.getCause()).getStatus().getCode());

            String tenantSource = key("move_tenant_source");
            String tenantDestination = key("move_tenant_destination");
            client.create(tenantSource, null, v("value"), null, 1, TIMEOUT).get();
            MoveResponse response = stub.moveData(ExchangeRequest.newBuilder()
                    .setSrcKey(KeyValueUtils.buildKey(bytes(tenantSource), null, 1, 1024))
                    .setDstKey(KeyValueUtils.buildKey(bytes(tenantDestination), null, 2, 1024))
                    .setAllowCrossPartition(true).build()).get();
            assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, response.getResult());
            assertTrue(client.containsKey(tenantSource, 1).get());
        } finally {
            channel.shutdownNow();
        }
    }
}
