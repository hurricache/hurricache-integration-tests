package com.hurricache.client.cluster.smart;

import com.hurricache.client.FastCacheAsyncSmartClient;
import com.hurricache.client.intf.HurriCacheClientInterface;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.Mode;
import com.hurricache.lifecycle.LifecycleTestBase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import java.time.Duration;
import java.util.List;

/** Lifecycle (valgrind/ASan) against a 3-node cluster via SmartClient. */
public class ClusterLifecycleTest extends LifecycleTestBase {

    @BeforeEach
    void setUp() {
        closeClient();
    }

    @AfterEach
    void tearDown() {
        closeClient();
    }

    @Override
    protected HurriCacheClientInterface getClient() {
        return new FastCacheAsyncSmartClient(
                List.of("192.168.0.123:51000", "192.168.0.123:61000", "192.168.0.123:21000"),
                0, TIMEOUT);
    }

    @Override
    protected void awaitAbsent(byte[] k, KeyHintData hint) {
        FastCacheAsyncSmartClient smart = (FastCacheAsyncSmartClient) c();
        com.hurricache.TestBaseCluster.assertEventually(
                "Key is still present after remove: " + new String(k),
                () -> !smart.setMode(Mode.MASTER).containsKey(k, hint, 0, TIMEOUT).get()
                        && !smart.setMode(Mode.BACKUP).containsKey(k, hint, 0, TIMEOUT).get());
    }

    @Override
    protected void awaitKey(byte[] k, KeyHintData hint) {
        FastCacheAsyncSmartClient smart = (FastCacheAsyncSmartClient) c();
        com.hurricache.TestBaseCluster.assertEventually(
                "Key was not replicated: " + new String(k),
                () -> smart.setMode(Mode.MASTER).containsKey(k, hint, 0, TIMEOUT).get()
                        && smart.setMode(Mode.BACKUP).containsKey(k, hint, 0, TIMEOUT).get());
    }
}