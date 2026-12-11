package com.hurricache.client.cluster.migration;

import org.junit.jupiter.api.Test;

/** Read-heavy profile: 5% versioned updates, 5% atomic increments, 90% reads. */
class MigrationReadHeavyTest extends BaseClusterMigrationTest {

    @Override protected double updateWeight() { return 0.05; }
    @Override protected double addWeight() { return 0.05; }
    @Override protected double getWeight() { return 0.9; }

    @Test
    void runForever() throws Exception {
        runEngine("read-heavy");
    }
}
