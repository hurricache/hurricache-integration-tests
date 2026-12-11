/*
 * HurriCache Java Client - Redis Compatibility Tests
 * Copyright (C) 2024 Sber Bank GCR
 *
 * This program is free software: you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation, either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU General Public License for more details.
 */
package com.hurricache.client.standalone.redis;

import com.hurricache.redis.RedisCompatibilityTestBase;

/**
 * Base for standalone Redis compatibility tests: RESP endpoint is the
 * standalone redis_connector (default 63790, see config.yaml), overridable
 * via -Dhurricache.test.redisPort.
 */
public abstract class StandaloneRedisTestBase extends RedisCompatibilityTestBase {

    @Override
    protected int getRedisPort() {
        return Integer.getInteger("hurricache.test.redisPort", 63790);
    }
}
