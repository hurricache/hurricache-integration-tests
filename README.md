# HurriCache Integration Tests

Integration tests for [HurriCache](https://github.com/hurricache/hurricache) using the
[Java client](https://github.com/hurricache/hurricache-java-client). These tests require
running HurriCache servers — they are kept separate from the client repository, which
contains only unit tests.

## Layout

- `com.hurricache.client.standalone.simple` — standalone server tests (gRPC, port 40000)
- `com.hurricache.client.standalone.redis` — standalone RESP tests (redis_connector, port 63790)
- `com.hurricache.client.standalone.stress` / `.storage` — standalone stress and persistence
- `com.hurricache.client.cluster.smart` — cluster tests via SmartClient
- `com.hurricache.client.cluster.redis` — cluster RESP tests (node-0, port 6379)
- `com.hurricache.client.cluster.stress` / `.migration` / `.payload` / `.leaks` — cluster scenarios
- `com.hurricache.redis` / `com.hurricache.redisconnector` — RESP connector and perf tests

## Running

The easiest way is the release script in the server repository, which builds the server,
starts standalone and cluster, and runs the matching phases:

```bash
/ext/fastcache/release-and-test.sh            # full run (~40 min)
SKIP_BUILD=1 /ext/fastcache/release-and-test.sh   # skip the server rebuild
```

Or manually against already running servers:

```bash
# standalone: server-fastcache-standalone -config-file /ext/fastcache/config.yaml
mvn test -Dtest='com.hurricache.client.standalone.**'

# cluster: /ext/fastcache/start_cluster
mvn test -Dtest='com.hurricache.client.cluster.**'
```

## Client version

The client artifact is resolved from JitPack (`com.github.hurricache:hurricache-java-client`).
To test a locally built client instead:

```bash
cd /ext/hurricache-java-client && mvn install -DskipTests
cd /ext/hurricache-integration-tests && mvn test \
    -Dhurricache.client.groupId=com.hurricache \
    -Dhurricache.client.artifactId=hurricache-client \
    -Dhurricache.client.version=1.0-SNAPSHOT
```

Useful properties: `-Dhurricache.test.redisPort=63790` (standalone RESP port override),
`-Dhurricache.test.replicationLagMs=500`.
