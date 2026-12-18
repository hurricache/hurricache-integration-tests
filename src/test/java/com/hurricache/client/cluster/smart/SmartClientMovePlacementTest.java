package com.hurricache.client.cluster.smart;

import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.Mode;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SmartClientMovePlacementTest extends ClusterMoveTestSupport {
    @Test
    void destinationUsesSourceWeakHashAndReturnsFullHint() throws Exception {
        String source = key("move_cluster_placement_source");
        String destination = key("move_cluster_placement_destination");
        KeyHintData sourceHint = client.setMode(Mode.MASTER).create(source, v("value")).get();
        awaitReplicated(source, sourceHint);
        KeyHintData destinationPlacement = samePartition(sourceHint);

        MoveResult result = move(MoveEndpoint.scalar(bytes(source), sourceHint),
                MoveEndpoint.scalar(bytes(destination), destinationPlacement)).get();

        assertTrue(result.isSuccess(), result.getMessage());
        assertEquals(sourceHint.getWeek_hash(), result.getHint().getWeek_hash());
        assertTrue(result.getHint().hasStrongHash());
        assertEquals("value", str(client.setMode(Mode.MASTER).get(destination, result.getHint()).get()));
        waitForCondition(() -> "value".equals(str(client.setMode(Mode.BACKUP)
                        .get(destination, result.getHint()).get())),
                REPLICATION_TIMEOUT, Duration.ofMillis(20));
    }
}
