package mc.weavery.loom.velocityfront;

import com.google.gson.JsonObject;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.nio.file.Path;
import java.util.Base64;
import java.util.Set;
import static org.junit.jupiter.api.Assertions.*;

class FrontProtocolTest {
    private static final String S = "0123456789abcdef0123456789abcdef";

    private static FrontConfig cfg() {
        SourceIpAllowlist allow = SourceIpAllowlist.parse("127.0.0.0/8,::1/128", "lab");
        return new FrontConfig(URI.create("https://127.0.0.1:18101/v1/entry/admit"), "front-1", "bridge-1", "w8-lab", "unitized", 777, "offline", 1500, 1500, 1500, "lab", allow, Path.of("unused"), Path.of("unused"), Path.of("unused"));
    }

    @Test void offlineUuidMatchesB1Vectors() {
        assertEquals("b50ad385-829d-3141-a216-7e7d7539ba7f", LoomVelocityFront.OfflineIdentity.uuid("Notch"));
        assertEquals("0f108f32-520e-349c-81c4-3784941977eb", LoomVelocityFront.OfflineIdentity.uuid("SpikeP1"));
        assertThrows(FrontReject.class, () -> LoomVelocityFront.OfflineIdentity.uuid("bad name"));
    }

    @Test void admitRequestHasExactB1FieldsAndMode() {
        FrontConfig cfg = cfg();
        String request = Protocol.buildAdmitRequest(cfg, S, S, "0f108f32-520e-349c-81c4-3784941977eb", "SpikeP1", "127.0.0.1", 1000, 2500);
        JsonObject o = StrictJson.object(StrictJson.parse(request, 16 * 1024));
        assertEquals(Set.of("schema", "request_id", "front_id", "request_nonce", "player_uuid", "player_name", "entry_world", "mode", "client_protocol", "peer_ip", "issued_at_ms", "expires_at_ms"), o.keySet());
        assertEquals("loom.entry.b.admission.request/v1", o.get("schema").getAsString());
        assertEquals("unitized", o.get("mode").getAsString());
        assertEquals(777, o.get("client_protocol").getAsInt());
        assertEquals(1500, o.get("expires_at_ms").getAsLong() - o.get("issued_at_ms").getAsLong());
    }

    @Test void strictJsonRejectsDuplicateAndTrailing() {
        assertThrows(FrontReject.class, () -> StrictJson.parse("{\"a\":1,\"a\":2}", 1024));
        assertThrows(FrontReject.class, () -> StrictJson.parse("{\"a\":1} {}", 1024));
        assertThrows(FrontReject.class, () -> StrictJson.parse("{\"a\":" + "x".repeat(2000) + "}", 1024));
        JsonObject o = StrictJson.object(StrictJson.parse("{\"a\":1}", 1024));
        assertThrows(FrontReject.class, () -> StrictJson.checkKeys(o, Set.of("b"), Set.of("a")));
    }

    @Test void admitResponseParsesGrantAndRejectsBadBinding() {
        FrontConfig cfg = cfg();
        String body = admitResponse();
        Protocol.AdmitResult admit = Protocol.parseAdmitResponse(body, S, cfg, 2000);
        assertEquals("route", admit.decision());
        assertEquals("w8-lab", admit.entryWorld());
        assertEquals("127.0.0.1:18201", admit.backendServer());
        assertEquals("0f108f32-520e-349c-81c4-3784941977eb", admit.grant().playerUuid());
        assertEquals(32, admit.grant().grantId().length());
        assertEquals("bridge-1", cfg.bridgeId);
        assertThrows(FrontReject.class, () -> Protocol.parseAdmitResponse(body, "ffffffffffffffffffffffffffffffff", cfg, 2000));
        assertThrows(FrontReject.class, () -> Protocol.parseAdmitResponse(admitResponse().replace("\"mode\":\"unitized\"", "\"mode\":\"ModeUnitized\""), S, cfg, 2000));
        assertThrows(FrontReject.class, () -> Protocol.parseAdmitResponse(body, S, cfg, 999999));
    }

    @Test void bridgeRequestAndResponseAreStrict() {
        FrontConfig cfg = cfg();
        Protocol.AdmitResult admit = Protocol.parseAdmitResponse(admitResponse(), S, cfg, 2000);
        String register = Protocol.buildBridgeRegisterRequest(cfg, S, "127.0.0.1", 2100, admit);
        JsonObject r = StrictJson.object(StrictJson.parse(register, 8 * 1024));
        assertEquals(Set.of("schema", "request_id", "front_id", "bridge_id", "node_id", "player_uuid", "session_epoch", "peer_ip", "grant", "observed_at_ms"), r.keySet());
        assertEquals("bridge-1", r.get("bridge_id").getAsString());
        assertEquals("node-a", r.get("node_id").getAsString());
        assertEquals(4, r.get("grant").getAsJsonObject().keySet().size());
        String bridgeBody = "{\"schema\":\"loom.entry.b.bridge.register.response/v1\",\"request_id\":\"" + S + "\",\"ok\":true,\"reason\":\"active\",\"bridge_id\":\"bridge-1\",\"node_id\":\"node-a\",\"connection_id\":\"" + S + "\",\"grant_id\":\"" + admit.grant().grantId() + "\",\"endpoint\":\"127.0.0.1:45678\",\"expires_at_ms\":3000}";
        Protocol.BridgeEndpoint ep = Protocol.parseBridgeRegisterResponse(bridgeBody, S, cfg, admit, 2000);
        assertEquals(45678, ep.endpointAddress().port());
        assertEquals("node-a", ep.nodeId());
        assertThrows(FrontReject.class, () -> Protocol.parseBridgeRegisterResponse(bridgeBody.replace("127.0.0.1:45678", "10.0.0.1:45678"), S, cfg, admit, 2000));
        String fail = "{\"schema\":\"loom.entry.b.bridge.register.response/v1\",\"request_id\":\"" + S + "\",\"ok\":false,\"reason\":\"grant_expired\"}";
        FrontReject rejected = assertThrows(FrontReject.class, () -> Protocol.parseBridgeRegisterResponse(fail, S, cfg, admit, 2000));
        assertTrue(rejected.reason.contains("grant_expired"));
    }

    private static String admitResponse() {
        String uuid = "0f108f32-520e-349c-81c4-3784941977eb";
        JsonObject anchor = new JsonObject();
        anchor.addProperty("owner_node", "node-a"); anchor.addProperty("owner_epoch", 1); anchor.addProperty("lease_term", 1); anchor.addProperty("lease_expires_at_ms", 12000);
        JsonObject grant = new JsonObject();
        grant.addProperty("grant_id", S); grant.addProperty("player_uuid", uuid); grant.addProperty("entry_world", "w8-lab");
        grant.addProperty("pr_a_world", "w8-lab"); grant.addProperty("mapping_revision", 1); grant.addProperty("mode", "unitized");
        grant.addProperty("owner_node", "node-a"); grant.addProperty("unit_id", "U1"); grant.addProperty("backend_server", "127.0.0.1:18201");
        grant.addProperty("ownership_epoch", 1); grant.addProperty("authority_version", 1); grant.addProperty("route_version", 1); grant.addProperty("session_epoch", 1);
        grant.addProperty("ingress_endpoint_id", "front-1"); grant.addProperty("nonce", S); grant.addProperty("control_epoch", S); grant.addProperty("revision", 1);
        grant.add("global_anchor", anchor); grant.addProperty("issued_at_ms", 1000); grant.addProperty("expires_at_ms", 3000);
        String payload = grant.toString();
        JsonObject env = new JsonObject();
        env.addProperty("schema", "loom.entry.b.selectiongrant/v1");
        env.addProperty("payload_b64", Base64.getEncoder().encodeToString(payload.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        env.addProperty("key_id", "11".repeat(32)); env.addProperty("signature_b64", Base64.getEncoder().encodeToString(new byte[64]));
        JsonObject response = new JsonObject();
        response.addProperty("schema", "loom.entry.b.admission.response/v1");
        response.addProperty("request_id", S); response.addProperty("decision", "route"); response.addProperty("reason", "active");
        response.addProperty("entry_world", "w8-lab"); response.addProperty("pr_a_world", "w8-lab"); response.addProperty("mapping_revision", 1);
        response.addProperty("mode", "unitized"); response.addProperty("owner_node", "node-a"); response.addProperty("unit_id", "U1");
        response.addProperty("ownership_epoch", 1); response.addProperty("authority_version", 1); response.addProperty("route_version", 1); response.addProperty("session_epoch", 1);
        response.addProperty("backend_server", "127.0.0.1:18201"); response.addProperty("expires_at_ms", 3000); response.add("selection_grant", env);
        return response.toString();
    }
}
