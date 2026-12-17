package com.hurricache.client.cluster.smart;

import com.hurricache.TestBaseCluster;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;
import com.hurricache.client.intf.Mode;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SmartClientMoveTest extends TestBaseCluster {
    @Test
    void moveReplicatesFromMasterToBackup() throws Exception {
        String queue = "move_cluster_queue_" + UUID.randomUUID();
        KeyHintData queueHint = client.setMode(Mode.MASTER).createQueue(queue, List.of(v("job"))).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(queue, queueHint).get());

        final String current = "move_cluster_current_" + UUID.randomUUID();
        final KeyHintData currentHint = KeyHintData.of(null, queueHint.getWeek_hash());

        MoveResult result = client.setMode(Mode.MASTER)
                .move(MoveEndpoint.at(bytes(queue), queueHint, 0),
                      MoveEndpoint.scalar(bytes(current), currentHint), true)
                .get();

        assertTrue(result.isSuccess(), result.getMessage());
        assertEquals("job", str(result.getValue()));
        assertEquals(0, client.setMode(Mode.MASTER).getSize(queue, queueHint).get());
        waitForCondition(() -> client.setMode(Mode.BACKUP).getSize(queue, queueHint).get() == 0);
        assertEquals(currentHint.getWeek_hash(), result.getHint().getWeek_hash());
        assertTrue(result.getHint().hasStrongHash());
        assertEquals("job", str(client.setMode(Mode.MASTER).get(current, result.getHint()).get()));
        waitForCondition(() -> "job".equals(str(client.setMode(Mode.BACKUP)
                .get(current, result.getHint()).get())));
    }
}
