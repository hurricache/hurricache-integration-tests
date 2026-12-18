package com.hurricache.client.cluster.smart;

import com.hurricache.TestBaseCluster;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.Mode;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;

import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

abstract class ClusterMoveTestSupport extends TestBaseCluster {
    protected static final Duration TIMEOUT = Duration.ofSeconds(20);
    protected static final Duration REPLICATION_TIMEOUT = Duration.ofSeconds(10);

    protected String key(String prefix) {
        return prefix + "_" + UUID.randomUUID();
    }

    protected KeyHintData samePartition(KeyHintData sourceHint) {
        return KeyHintData.of(null, sourceHint.getWeek_hash());
    }

    protected CompletableFuture<MoveResult> move(MoveEndpoint source, MoveEndpoint destination) {
        return move(source, destination, false, 0);
    }

    protected CompletableFuture<MoveResult> move(MoveEndpoint source, MoveEndpoint destination,
                                                 boolean allowCrossPartition, int clientId) {
        return client.setMode(Mode.MASTER)
                .move(source, destination, allowCrossPartition, true, clientId, TIMEOUT);
    }

    protected void awaitReplicated(String key, KeyHintData hint) {
        waitForCondition(() -> client.setMode(Mode.MASTER).containsKey(key, hint).get()
                        && client.setMode(Mode.BACKUP).containsKey(key, hint).get(),
                REPLICATION_TIMEOUT, Duration.ofMillis(20));
    }
}
