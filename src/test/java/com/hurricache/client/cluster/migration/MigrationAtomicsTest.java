package com.hurricache.client.cluster.migration;

import org.junit.jupiter.api.Test;

/** Atomics profile: 70% atomic increments, 30% reads (counters only, exact sum verification). */
class MigrationAtomicsTest extends BaseClusterMigrationTest {

    @Override protected double updateWeight() { return 0.0; }
    @Override protected double addWeight() { return 0.7; }
    @Override protected double getWeight() { return 0.3; }

    @Test
    void runForever() throws Exception {
        runEngine("atomics");
    }
}
