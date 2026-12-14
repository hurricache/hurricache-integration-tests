package com.hurricache.client.standalone.simple;

import com.hurricache.client.FastCacheAsyncStandaloneClient;
import com.hurricache.client.intf.HurriCacheClientInterface;
import com.hurricache.lifecycle.LifecycleTestBase;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

/** Lifecycle (valgrind/ASan) against a standalone server on :40000. */
public class StandaloneLifecycleTest extends LifecycleTestBase {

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
        return new FastCacheAsyncStandaloneClient("127.0.0.1", 40000, 0, TIMEOUT);
    }
}
