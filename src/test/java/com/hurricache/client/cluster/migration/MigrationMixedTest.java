package com.hurricache.client.cluster.migration;

import org.junit.jupiter.api.Test;

/** Mixed profile: 40% versioned updates, 20% atomic increments, 40% reads. */
class MigrationMixedTest extends BaseClusterMigrationTest {

    @Override protected double updateWeight() { return 0.4; }
    @Override protected double addWeight() { return 0.2; }
    @Override protected double getWeight() { return 0.4; }

    @Test
    void runForever() throws Exception {
        runEngine("mixed");
    }
}
