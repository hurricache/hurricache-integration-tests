package com.hurricache.client.standalone.simple;

import com.hurricache.TestBase;
import com.hurricache.client.KeyValueUtils;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;
import com.hurricache.grpc.ExchangeRequest;
import com.hurricache.grpc.HurriCacheGrpcServiceGrpc;
import com.hurricache.grpc.MoveResponse;
import io.grpc.ManagedChannel;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SwapFailureScenariosTest extends TestBase {
    private static final Duration TIMEOUT = Duration.ofSeconds(20);

    private String key(String prefix) {
        return prefix + "_" + UUID.randomUUID();
    }

    private KeyHintData samePartition(KeyHintData source) {
        return KeyHintData.of(null, source.getWeek_hash());
    }

    @Test
    void missingKeysAndElementsHaveDistinctStatuses() throws Exception {
        String destination = key("swap_missing_destination");
        KeyHintData destinationHint = client.create(destination, v("destination")).get();
        KeyHintData missingSourceHint = KeyHintData.of(999999, destinationHint.getWeek_hash());
        assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_SRC_NOT_FOUND,
                client.swap(MoveEndpoint.scalar(bytes(key("swap_missing_source")), missingSourceHint),
                        MoveEndpoint.scalar(bytes(destination), destinationHint)).get().getStatus());

        String source = key("swap_existing_source");
        KeyHintData sourceHint = client.create(source, v("source")).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_DST_NOT_FOUND,
                client.swap(MoveEndpoint.scalar(bytes(source), sourceHint),
                        MoveEndpoint.scalar(bytes(key("swap_absent_destination")), samePartition(sourceHint)))
                        .get().getStatus());
        assertEquals("source", str(client.get(source, sourceHint).get()));

        String list = key("swap_missing_list_elements");
        KeyHintData listHint = client.createList(list, List.of(v("value"))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_SRC_NOT_FOUND,
                client.swap(MoveEndpoint.at(bytes(list), listHint, 9),
                        MoveEndpoint.at(bytes(list), listHint, 0)).get().getStatus());
        assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_DST_NOT_FOUND,
                client.swap(MoveEndpoint.at(bytes(list), listHint, 0),
                        MoveEndpoint.at(bytes(list), listHint, 9)).get().getStatus());

        String map = key("swap_missing_map_elements");
        KeyHintData mapHint = client.createMap(map, java.util.Map.of(p("present"), v("value"))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_SRC_NOT_FOUND,
                client.swap(MoveEndpoint.keyed(bytes(map), mapHint, bytes("absent")),
                        MoveEndpoint.keyed(bytes(map), mapHint, bytes("present"))).get().getStatus());
        assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_DST_NOT_FOUND,
                client.swap(MoveEndpoint.keyed(bytes(map), mapHint, bytes("present")),
                        MoveEndpoint.keyed(bytes(map), mapHint, bytes("absent"))).get().getStatus());
    }

    @Test
    void setAndOrderedSetAreNotAddressableForSwap() throws Exception {
        String scalar = key("swap_unsupported_scalar");
        KeyHintData scalarHint = client.create(scalar, v("scalar")).get();
        String set = key("swap_unsupported_set");
        KeyHintData setHint = client.createSet(set, samePartition(scalarHint), List.of(v("value"))).get();
        MoveResult setResult = client.swap(MoveEndpoint.scalar(bytes(scalar), scalarHint),
                MoveEndpoint.keyed(bytes(set), setHint, bytes("value"))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, setResult.getStatus());

        String ordered = key("swap_unsupported_ordered");
        KeyHintData orderedHint = client.createOrderedSet(ordered, samePartition(scalarHint),
                List.of(ov(bytes("value"), 7L))).get();
        MoveResult orderedResult = client.swap(MoveEndpoint.scalar(bytes(scalar), scalarHint),
                MoveEndpoint.ordered(bytes(ordered), orderedHint, op(bytes("value"), 7L))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, orderedResult.getStatus());
        assertEquals("scalar", str(client.get(scalar, scalarHint).get()));
    }

    @Test
    void invalidSelectorsAreRejectedWithoutMutation() throws Exception {
        String scalar = key("swap_invalid_scalar");
        KeyHintData scalarHint = client.create(scalar, v("value")).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE,
                client.swap(MoveEndpoint.at(bytes(scalar), scalarHint, 0),
                        MoveEndpoint.scalar(bytes(scalar), scalarHint)).get().getStatus());

        String list = key("swap_invalid_list");
        KeyHintData listHint = client.createList(list, List.of(v("value"))).get();
        assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE,
                client.swap(MoveEndpoint.scalar(bytes(list), listHint),
                        MoveEndpoint.at(bytes(list), listHint, 0)).get().getStatus());
        assertEquals(List.of("value"), client.getList(list, listHint).get().stream().map(this::str).toList());
    }

    @Test
    void expiredSourceAndDestinationAreNotFound() throws Exception {
        String source = key("swap_expired_source");
        String destination = key("swap_expired_destination");
        KeyHintData sourceHint = client.create(source, null, v("source"), Duration.ofMillis(50), 0, TIMEOUT).get();
        KeyHintData destinationHint = client.create(destination, samePartition(sourceHint), v("destination")).get();
        Thread.sleep(150);
        assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_SRC_NOT_FOUND,
                client.swap(MoveEndpoint.scalar(bytes(source), sourceHint),
                        MoveEndpoint.scalar(bytes(destination), destinationHint)).get().getStatus());

        String liveSource = key("swap_live_source");
        String expiredDestination = key("swap_expired_destination_only");
        KeyHintData liveHint = client.create(liveSource, v("source")).get();
        KeyHintData expiredHint = client.create(expiredDestination, samePartition(liveHint), v("destination"),
                Duration.ofMillis(50), 0, TIMEOUT).get();
        Thread.sleep(150);
        assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_DST_NOT_FOUND,
                client.swap(MoveEndpoint.scalar(bytes(liveSource), liveHint),
                        MoveEndpoint.scalar(bytes(expiredDestination), expiredHint)).get().getStatus());
        assertEquals("source", str(client.get(liveSource, liveHint).get()));
    }

    @Test
    void malformedRequestsAndDifferentTenantsAreRejected() throws Exception {
        ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", 40000).usePlaintext().build();
        try {
            var stub = HurriCacheGrpcServiceGrpc.newFutureStub(channel);
            ExecutionException malformed = assertThrows(ExecutionException.class,
                    () -> stub.swapData(ExchangeRequest.newBuilder().build()).get());
            assertEquals(Status.Code.DATA_LOSS,
                    assertInstanceOf(StatusRuntimeException.class, malformed.getCause()).getStatus().getCode());

            String source = key("swap_tenant_source");
            KeyHintData sourceHint = client.create(source, null, v("value"), null, 1, TIMEOUT).get();
            String destination = key("swap_tenant_destination");
            client.create(destination, samePartition(sourceHint), v("other"), null, 2, TIMEOUT).get();
            MoveResponse response = stub.swapData(ExchangeRequest.newBuilder()
                    .setSrcKey(KeyValueUtils.buildKey(bytes(source), sourceHint, 1, 1024))
                    .setDstKey(KeyValueUtils.buildKey(bytes(destination), null, 2, 1024)).build()).get();
            assertEquals(com.hurricache.grpc.ExchangeResult.MOVE_NOT_APPLICABLE, response.getResult());
            assertTrue(client.containsKey(source, 1).get());
        } finally {
            channel.shutdownNow();
        }
    }

    @Test
    void returnValueFlagDoesNotProduceSwapPayload() throws Exception {
        ManagedChannel channel = NettyChannelBuilder.forAddress("127.0.0.1", 40000).usePlaintext().build();
        try {
            String source = key("swap_return_source");
            KeyHintData sourceHint = client.create(source, v("source")).get();
            String destination = key("swap_return_destination");
            KeyHintData destinationHint = client.create(destination, samePartition(sourceHint), v("destination")).get();
            MoveResponse response = HurriCacheGrpcServiceGrpc.newFutureStub(channel).swapData(ExchangeRequest.newBuilder()
                    .setSrcKey(KeyValueUtils.buildKey(bytes(source), sourceHint, 0, 1024))
                    .setDstKey(KeyValueUtils.buildKey(bytes(destination), destinationHint, 0, 1024))
                    .setReturnValue(true).build()).get();
            assertEquals(com.hurricache.grpc.ExchangeResult.SWAP_OK, response.getResult());
            assertFalse(response.hasValue());
            assertEquals("destination", str(client.get(source, sourceHint).get()));
            assertEquals("source", str(client.get(destination, destinationHint).get()));
        } finally {
            channel.shutdownNow();
        }
    }
}
