package com.hurricache.client.cluster.migration;

import org.junit.jupiter.api.Test;

/** Write-heavy profile: 60% versioned updates, 30% atomic increments, 10% reads. */
class MigrationWriteHeavyTest extends BaseClusterMigrationTest {

    @Override protected double updateWeight() { return 0.6; }
    @Override protected double addWeight() { return 0.3; }
    @Override protected double getWeight() { return 0.1; }

    @Test
    void runForever() throws Exception {
        runEngine("write-heavy");
    }
}
