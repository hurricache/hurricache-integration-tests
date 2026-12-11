package com.hurricache;

import com.hurricache.client.TlsConfig;

/**
 * Общий переключатель TLS для тестов: собирает {@link TlsConfig} из системных
 * свойств. Без {@code hurricache.tls.ca} возвращает null — клиент работает в
 * plaintext, как раньше.
 *
 * <pre>
 * -Dhurricache.tls.ca=/path/ca.pem        — верификация сервера по CA
 * -Dhurricache.tls.cert=/path/cert.pem    — клиентский сертификат (mTLS, вместе с key)
 * -Dhurricache.tls.key=/path/key.pem      — ключ клиентского сертификата
 * -Dhurricache.tls.serverName=grpc.hurricache — override ожидаемого имени сертификата
 * </pre>
 */
public final class TlsTestConfig {

    private TlsTestConfig() {
    }

    public static TlsConfig fromSystemProperties() {
        String ca = System.getProperty("hurricache.tls.ca");
        if (ca == null || ca.isEmpty()) {
            return null;
        }
        TlsConfig.Builder builder = TlsConfig.builder().caFile(ca);
        String cert = System.getProperty("hurricache.tls.cert");
        if (cert != null && !cert.isEmpty()) {
            builder.certFile(cert).keyFile(System.getProperty("hurricache.tls.key"));
        }
        String serverName = System.getProperty("hurricache.tls.serverName");
        if (serverName != null && !serverName.isEmpty()) {
            builder.serverName(serverName);
        }
        return builder.build();
    }
}
