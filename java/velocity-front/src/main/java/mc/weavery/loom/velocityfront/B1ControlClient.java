package mc.weavery.loom.velocityfront;

import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.TrustManagerFactory;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.security.KeyStore;
import java.security.PrivateKey;
import java.security.SecureRandom;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/** Real mTLS TLS1.3 + ALPN h2 client for the B1 admission and bridge register APIs. */
final class B1ControlClient {
    private final FrontConfig cfg;
    private final HttpClient http;
    private final SecureRandom random = new SecureRandom();

    B1ControlClient(FrontConfig cfg) {
        this.cfg = cfg;
        this.http = HttpClient.newBuilder()
                .sslContext(buildSslContext(cfg))
                .sslParameters(sslParameters())
                .version(HttpClient.Version.HTTP_2)
                .followRedirects(HttpClient.Redirect.NEVER)
                .connectTimeout(Duration.ofMillis(Math.min(cfg.timeoutMs, 2000)))
                .proxy(HttpClient.Builder.NO_PROXY)
                .build();
    }

    private static SSLParameters sslParameters() {
        SSLParameters parameters = new SSLParameters();
        parameters.setProtocols(new String[]{"TLSv1.3"});
        parameters.setApplicationProtocols(new String[]{"h2"});
        parameters.setEndpointIdentificationAlgorithm("HTTPS");
        return parameters;
    }

    private static SSLContext buildSslContext(FrontConfig cfg) {
        try {
            List<X509Certificate> chain = Pem.readCertificates(cfg.clientCert);
            PrivateKey key = Pem.readPrivateKey(cfg.clientKey);
            KeyStore keyStore = KeyStore.getInstance("PKCS12");
            char[] password = new char[0];
            keyStore.load(null, password);
            keyStore.setKeyEntry("front", key, password, chain.toArray(X509Certificate[]::new));
            KeyManagerFactory keyManagerFactory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
            keyManagerFactory.init(keyStore, password);
            List<X509Certificate> ca = Pem.readCertificates(cfg.caCert);
            KeyStore trustStore = KeyStore.getInstance("PKCS12");
            trustStore.load(null, password);
            for (int i = 0; i < ca.size(); i++) trustStore.setCertificateEntry("ca-" + i, ca.get(i));
            TrustManagerFactory trustManagerFactory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
            trustManagerFactory.init(trustStore);
            SSLContext context = SSLContext.getInstance("TLS");
            context.init(keyManagerFactory.getKeyManagers(), trustManagerFactory.getTrustManagers(), new SecureRandom());
            return context;
        } catch (FrontReject e) {
            throw e;
        } catch (Exception e) {
            throw new FrontReject("tls_material_invalid_" + e.getClass().getSimpleName());
        }
    }

    Protocol.AdmitResult admit(String playerUuid, String playerName, String peerIp, long nowMs) {
        String requestId = randomHex(16);
        String nonce = randomHex(16);
        long expiresAt = nowMs + cfg.requestTtlMs;
        if (expiresAt <= nowMs || expiresAt - nowMs > 2000) throw new FrontReject("request_ttl_invalid");
        String body = Protocol.buildAdmitRequest(cfg, requestId, nonce, playerUuid, playerName, peerIp, nowMs, expiresAt);
        byte[] response = post(cfg.controlUri, body, Duration.ofMillis(cfg.timeoutMs), 16 * 1024);
        return Protocol.parseAdmitResponse(decodeUtf8(response), requestId, playerUuid, cfg, System.currentTimeMillis());
    }

    Protocol.BridgeEndpoint registerBridge(Protocol.AdmitResult admit, String peerIp, long nowMs) {
        HostPort bridgeApi = HostPort.parseLoopback(admit.backendServer());
        URI uri;
        try { uri = new URI("https", null, bridgeApi.host(), bridgeApi.port(), "/v1/bridge/register", null, null); }
        catch (Exception e) { throw new FrontReject("bridge_url_invalid"); }
        String requestId = randomHex(16);
        String body = Protocol.buildBridgeRegisterRequest(cfg, requestId, peerIp, nowMs, admit);
        byte[] response = post(uri, body, Duration.ofMillis(cfg.bridgeTimeoutMs), 8 * 1024);
        return Protocol.parseBridgeRegisterResponse(decodeUtf8(response), requestId, cfg, admit, System.currentTimeMillis());
    }

    private byte[] post(URI uri, String body, Duration timeout, int maxBytes) {
        HttpRequest request = HttpRequest.newBuilder(uri)
                .timeout(timeout)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body, StandardCharsets.UTF_8))
                .build();
        HttpResponse<InputStream> response;
        try {
            response = http.send(request, HttpResponse.BodyHandlers.ofInputStream());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new FrontReject("control_interrupted");
        } catch (Exception e) {
            throw new FrontReject("control_io_" + e.getClass().getSimpleName());
        }
        try (InputStream stream = response.body()) {
            if (response.version() != HttpClient.Version.HTTP_2) throw new FrontReject("http2_required");
            if (response.statusCode() != 200) throw new FrontReject("http_status_" + response.statusCode());
            return readBounded(stream, maxBytes);
        } catch (IOException e) {
            throw new FrontReject("control_body_unreadable");
        }
    }

    static byte[] readBounded(InputStream stream, int maxBytes) throws IOException {
        ByteArrayOutputStream out = new ByteArrayOutputStream();
        byte[] buffer = new byte[1024];
        while (true) {
            int read = stream.read(buffer);
            if (read < 0) return out.toByteArray();
            if (out.size() + read > maxBytes) throw new FrontReject("body_too_large");
            out.write(buffer, 0, read);
        }
    }

    private static String decodeUtf8(byte[] bytes) {
        try {
            return StandardCharsets.UTF_8.newDecoder()
                    .onMalformedInput(CodingErrorAction.REPORT)
                    .onUnmappableCharacter(CodingErrorAction.REPORT)
                    .decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException e) {
            throw new FrontReject("invalid_utf8");
        }
    }

    private String randomHex(int bytes) {
        byte[] data = new byte[bytes];
        random.nextBytes(data);
        return java.util.HexFormat.of().formatHex(data);
    }
}
