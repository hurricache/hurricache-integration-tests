package com.hurricache.client.cluster.smart;

import com.hurricache.TestBaseCluster;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;
import com.hurricache.client.intf.Mode;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class SmartClientMoveTest extends TestBaseCluster {
    private String debugCall(Callable<?> call) {
        try {
            return String.valueOf(call.call());
        } catch (Exception e) {
            return "ERROR " + e;
        }
    }

    @Test
    void moveReplicatesFromMasterToBackup() throws Exception {
        String queue = "move_cluster_queue_" + UUID.randomUUID();
        KeyHintData queueHint = client.setMode(Mode.MASTER).createQueue(queue, List.of(v("job"))).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).containsKey(queue, queueHint).get()
                && client.setMode(Mode.MASTER).containsKey(queue, queueHint).get());

        final String current = "move_cluster_current_" + UUID.randomUUID();
        final KeyHintData currentHint = KeyHintData.of(null, queueHint.getWeek_hash());

        MoveResult result = client.setMode(Mode.MASTER)
                .move(MoveEndpoint.at(bytes(queue), queueHint, 0),
                      MoveEndpoint.scalar(bytes(current), currentHint), true)
                .get();

        if (!result.isSuccess()) {
            System.out.println("MOVE DEBUG result=" + result.getStatus() + ", message=" + result.getMessage()
                    + ", destinationHint=" + result.getHint());
            System.out.println("MOVE DEBUG queue=" + queue + ", hint=" + queueHint
                    + ", current=" + current + ", currentHint=" + currentHint
                    + ", masterExists=" + debugCall(() -> client.setMode(Mode.MASTER).containsKey(queue, queueHint).get())
                    + ", backupExists=" + debugCall(() -> client.setMode(Mode.BACKUP).containsKey(queue, queueHint).get())
                    + ", masterSize=" + debugCall(() -> client.setMode(Mode.MASTER).getSize(queue, queueHint).get())
                    + ", backupSize=" + debugCall(() -> client.setMode(Mode.BACKUP).getSize(queue, queueHint).get())
                    + ", destinationExists=" + debugCall(() -> client.setMode(Mode.MASTER)
                            .containsKey(current, result.getHint()).get()));
        }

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

    @Test
    void concurrentQueueHandoffsHaveNoDuplicatesOrLossOnMasterAndBackup() throws Exception {
        String queue = "move_cluster_concurrent_queue_" + UUID.randomUUID();
        int jobCount = 64;
        List<com.hurricache.client.intf.Variant> jobs = new ArrayList<>();
        for (int i = 0; i < jobCount; ++i) jobs.add(v("job-" + i));
        KeyHintData queueHint = client.setMode(Mode.MASTER).createQueue(queue, jobs).get();
        waitForCondition(() -> client.setMode(Mode.BACKUP).getSize(queue, queueHint).get() == jobCount
                && client.setMode(Mode.MASTER).getSize(queue, queueHint).get() == jobCount);
        List<String> claimed = Collections.synchronizedList(new ArrayList<>());
        List<CompletableFuture<Void>> workers = new ArrayList<>();

        for (int worker = 0; worker < 4; ++worker) {
            final String current = queue + ":current:" + worker;
            final KeyHintData currentPlacement = KeyHintData.of(null, queueHint.getWeek_hash());
            workers.add(CompletableFuture.runAsync(() -> {
                while (true) {
                    MoveResult result = client.setMode(Mode.MASTER)
                            .move(MoveEndpoint.at(bytes(queue), queueHint, 0),
                                    MoveEndpoint.scalar(bytes(current), currentPlacement), true).join();
                    if (result.getStatus() == com.hurricache.grpc.ExchangeResult.MOVE_SRC_NOT_FOUND) return;
                    if (!result.isSuccess()) throw new IllegalStateException(result.getMessage());
                    claimed.add(str(result.getValue()));
                    client.setMode(Mode.MASTER).remove(current, result.getHint()).join();
                }
            }));
        }
        CompletableFuture.allOf(workers.toArray(new CompletableFuture[0])).get();

        Collections.sort(claimed);
        List<String> expected = new ArrayList<>();
        for (int i = 0; i < jobCount; ++i) expected.add("job-" + i);
        Collections.sort(expected);
        if (!expected.equals(claimed)) {
            System.out.println("MOVE CONCURRENT DEBUG queue=" + queue + ", hint=" + queueHint
                    + ", claimed=" + claimed.size()
                    + ", masterExists=" + debugCall(() -> client.setMode(Mode.MASTER).containsKey(queue, queueHint).get())
                    + ", backupExists=" + debugCall(() -> client.setMode(Mode.BACKUP).containsKey(queue, queueHint).get())
                    + ", masterSize=" + debugCall(() -> client.setMode(Mode.MASTER).getSize(queue, queueHint).get())
                    + ", backupSize=" + debugCall(() -> client.setMode(Mode.BACKUP).getSize(queue, queueHint).get()));
        }
        assertEquals(expected, claimed);
        assertEquals(0, client.setMode(Mode.MASTER).getSize(queue, queueHint).get());
        waitForCondition(() -> client.setMode(Mode.BACKUP).getSize(queue, queueHint).get() == 0,
                Duration.ofSeconds(10), Duration.ofMillis(20));
    }
}
