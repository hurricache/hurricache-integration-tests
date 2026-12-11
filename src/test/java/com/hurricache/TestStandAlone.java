package com.hurricache;

import com.hurricache.client.FastCacheAsyncSimpleClient;
import com.hurricache.client.FastCacheAsyncSmartClient;
import com.hurricache.client.intf.OrderedPayload;
import com.hurricache.client.intf.Payload;
import com.hurricache.client.intf.Variant;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Base class for in-memory gRPC tests.
 * Provides a mock FastCache server implementation for testing the client without a physical server.
 */
public abstract class TestStandAlone {

    protected FastCacheAsyncSimpleClient client;
    private static final String ALPHA_NUMERIC_POOL = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789";

    private static final int KEY_SIZE = 1024;
    private static final int VALUE_SIZE = 2048;

    protected static String createRandomString(int size) {
        if (size <= 0) {
            return "";
        }

        StringBuilder sb = new StringBuilder(size);
        ThreadLocalRandom random = ThreadLocalRandom.current();

        for (int i = 0; i < size; i++) {
            int randomIndex = random.nextInt(ALPHA_NUMERIC_POOL.length());
            char randomChar = ALPHA_NUMERIC_POOL.charAt(randomIndex);
            sb.append(randomChar);
        }

        return sb.toString();
    }

    protected byte[] createLargePayload(int size) {
        byte[] bytes = UUID.randomUUID().toString().getBytes();
        byte[] payload = new byte[size];
        System.arraycopy(bytes, 0, payload, 0, bytes.length);
        for (int i = bytes.length; i < size; i++) {
            payload[i] = (byte) (i % 128);
        }
        return payload;
    }

    @BeforeEach
    void setUp() throws IOException {
        client = new FastCacheAsyncSimpleClient("127.0.0.1", 40000, 0, Duration.ofSeconds(5)) {
            @Override
            public Duration getDefaultTtl() {
                return Duration.ofMinutes(5);
            }
        };

    }

    @AfterEach
    void tearDown() throws InterruptedException {
        if (client != null) {
            client.shutdown();
        }
    }
    protected Variant v(String val) {
        return Variant.ofBytes(val.getBytes(StandardCharsets.UTF_8));
    }

    protected Payload p(String val) {
        return Payload.of(val.getBytes(StandardCharsets.UTF_8));
    }

    protected Payload p(byte[] val) {
        return Payload.of(val);
    }

    protected String str(Variant payload) {
        return new String(payload.bytesValue(), StandardCharsets.UTF_8);
    }
    protected String str(Payload payload) {
        return new String(payload.getValue(), StandardCharsets.UTF_8);
    }

    protected OrderedPayload op(Long order, String val) {
        return OrderedPayload.of(order, val.getBytes(StandardCharsets.UTF_8));
    }

}