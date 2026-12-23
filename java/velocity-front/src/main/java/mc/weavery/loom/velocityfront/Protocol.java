package mc.weavery.loom.velocityfront;

import com.google.gson.JsonObject;
import java.util.Base64;
import java.util.Set;
import java.util.UUID;

/** Strict B1 admission/bridge request and response code (no Gson reflection, no unknown fields). */
final class Protocol {
    static final String ADMISSION_SCHEMA = "loom.entry.b.admission.request/v1";
    static final String ADMISSION_RESPONSE_SCHEMA = "loom.entry.b.admission.response/v1";
    static final String SELECTION_GRANT_SCHEMA = "loom.entry.b.selectiongrant/v1";
    static final String BRIDGE_REGISTER_REQUEST_SCHEMA = "loom.entry.b.bridge.register.request/v1";
    static final String BRIDGE_REGISTER_RESPONSE_SCHEMA = "loom.entry.b.bridge.register.response/v1";
    static final String MODE_UNITIZED = "unitized";

    private static final Set<String> ADMIT_KEYS = Set.of("schema", "request_id", "decision", "reason", "entry_world",
            "pr_a_world", "mapping_revision", "mode", "owner_node", "unit_id", "ownership_epoch", "authority_version",
            "route_version", "session_epoch", "backend_server", "expires_at_ms", "selection_grant");
    private static final Set<String> ENVELOPE_KEYS = Set.of("schema", "payload_b64", "key_id", "signature_b64");
    private static final Set<String> GRANT_KEYS = Set.of("grant_id", "player_uuid", "entry_world", "pr_a_world", "mapping_revision",
            "mode", "owner_node", "unit_id", "backend_server", "ownership_epoch", "authority_version", "route_version",
            "session_epoch", "ingress_endpoint_id", "nonce", "control_epoch", "revision", "global_anchor", "issued_at_ms", "expires_at_ms");
    private static final Set<String> ANCHOR_KEYS = Set.of("owner_node", "owner_epoch", "lease_term", "lease_expires_at_ms");
    private static final Set<String> REGISTER_KEYS = Set.of("schema", "request_id", "front_id", "bridge_id", "node_id", "player_uuid",
            "session_epoch", "peer_ip", "grant", "observed_at_ms");
    private static final Set<String> REGISTER_RESPONSE_KEYS = Set.of("schema", "request_id", "ok", "reason", "bridge_id",
            "node_id", "connection_id", "grant_id", "endpoint", "expires_at_ms");

    record Envelope(String schema, String payloadB64, String keyId, String signatureB64) {}
    record Anchor(String ownerNode, long ownerEpoch, long leaseTerm, long leaseExpiresAtMs) {}
    record Grant(String grantId, String playerUuid, String entryWorld, String praWorld, long mappingRevision, String mode,
                  String ownerNode, String unitId, String backendServer, long ownershipEpoch, long authorityVersion,
                  long routeVersion, long sessionEpoch, String ingressEndpointId, String nonce, String controlEpoch,
                  long revision, Anchor anchor, long issuedAtMs, long expiresAtMs) {}
    record AdmitResult(String requestId, String decision, String reason, String entryWorld, String praWorld,
                       long mappingRevision, String mode, String ownerNode, String unitId, long ownershipEpoch,
                       long authorityVersion, long routeVersion, long sessionEpoch, String backendServer,
                       long expiresAtMs, Envelope envelope, Grant grant) {}
    record BridgeEndpoint(String requestId, String bridgeId, String nodeId, String connectionId, String grantId,
                          String endpoint, HostPort endpointAddress, long expiresAtMs) {}

    private Protocol() {}

    static String buildAdmitRequest(FrontConfig cfg, String requestId, String nonce, String playerUuid, String playerName,
                                    String peerIp, long issuedAtMs, long expiresAtMs) {
        JsonObject o = new JsonObject();
        o.addProperty("schema", ADMISSION_SCHEMA);
        o.addProperty("request_id", requestId);
        o.addProperty("front_id", cfg.frontId);
        o.addProperty("request_nonce", nonce);
        o.addProperty("player_uuid", playerUuid);
        o.addProperty("player_name", playerName);
        o.addProperty("entry_world", cfg.entryWorld);
        o.addProperty("mode", cfg.mode);
        o.addProperty("client_protocol", cfg.clientProtocol);
        o.addProperty("peer_ip", peerIp);
        o.addProperty("issued_at_ms", issuedAtMs);
        o.addProperty("expires_at_ms", expiresAtMs);
        return o.toString();
    }

    static String buildBridgeRegisterRequest(FrontConfig cfg, String requestId, String peerIp, long observedAtMs,
                                            AdmitResult admit) {
        JsonObject o = new JsonObject();
        o.addProperty("schema", BRIDGE_REGISTER_REQUEST_SCHEMA);
        o.addProperty("request_id", requestId);
        o.addProperty("front_id", cfg.frontId);
        o.addProperty("bridge_id", cfg.bridgeId);
        o.addProperty("node_id", admit.ownerNode());
        o.addProperty("player_uuid", admit.grant().playerUuid());
        o.addProperty("session_epoch", admit.grant().sessionEpoch());
        o.addProperty("peer_ip", peerIp);
        o.add("grant", envelopeJson(admit.envelope()));
        o.addProperty("observed_at_ms", observedAtMs);
        return o.toString();
    }

    static AdmitResult parseAdmitResponse(String body, String expectedRequestId, String expectedPlayerUuid, FrontConfig cfg, long nowMs) {
        JsonObject o = StrictJson.object(StrictJson.parse(body, 16 * 1024));
        StrictJson.checkKeys(o, ADMIT_KEYS, Set.of("schema", "request_id", "decision", "reason", "entry_world", "pr_a_world",
                "mapping_revision", "mode", "owner_node", "unit_id", "ownership_epoch", "authority_version", "route_version",
                "session_epoch", "backend_server", "expires_at_ms"));
        if (!ADMISSION_RESPONSE_SCHEMA.equals(StrictJson.string(o, "schema"))) throw new FrontReject("admission_schema");
        if (!expectedRequestId.equals(StrictJson.string(o, "request_id"))) throw new FrontReject("admission_request_id_mismatch");
        String decision = StrictJson.string(o, "decision");
        String reason = StrictJson.string(o, "reason");
        if (!"route".equals(decision)) throw new FrontReject("admission_" + decision + "_" + safeToken(reason));
        if (!o.has("selection_grant")) throw new FrontReject("selection_grant_missing");
        Envelope env = parseEnvelope(StrictJson.objectField(o, "selection_grant"));
        Grant grant = parseGrant(env.payloadB64(), nowMs);
        String entryWorld = StrictJson.string(o, "entry_world");
        String praWorld = StrictJson.string(o, "pr_a_world");
        long mapping = StrictJson.longValue(o, "mapping_revision");
        String mode = StrictJson.string(o, "mode");
        String owner = StrictJson.string(o, "owner_node");
        String unit = StrictJson.string(o, "unit_id");
        long ownershipEpoch = StrictJson.longValue(o, "ownership_epoch");
        long authority = StrictJson.longValue(o, "authority_version");
        long routeVersion = StrictJson.longValue(o, "route_version");
        long sessionEpoch = StrictJson.longValue(o, "session_epoch");
        String backend = StrictJson.string(o, "backend_server");
        long expires = StrictJson.longValue(o, "expires_at_ms");
        if (!cfg.entryWorld.equals(entryWorld) || !MODE_UNITIZED.equals(mode)) throw new FrontReject("admission_world_mode_mismatch");
        if (!grant.entryWorld().equals(entryWorld) || !grant.praWorld().equals(praWorld) || grant.mappingRevision() != mapping
                || !grant.mode().equals(mode) || !grant.ownerNode().equals(owner) || !grant.unitId().equals(unit)
                || grant.ownershipEpoch() != ownershipEpoch || grant.authorityVersion() != authority || grant.routeVersion() != routeVersion
                || grant.sessionEpoch() != sessionEpoch || !grant.backendServer().equals(backend) || grant.expiresAtMs() != expires) {
            throw new FrontReject("admission_grant_binding_mismatch");
        }
        if (!cfg.frontId.equals(grant.ingressEndpointId())) throw new FrontReject("grant_ingress_mismatch");
        if (!grant.playerUuid().equals(expectedPlayerUuid)) throw new FrontReject("grant_player_mismatch");
        HostPort.parseLoopback(backend); // bridge API endpoint, never the game backend
        if (expires <= nowMs) throw new FrontReject("admission_grant_expired");
        return new AdmitResult(expectedRequestId, decision, reason, entryWorld, praWorld, mapping, mode, owner, unit,
                ownershipEpoch, authority, routeVersion, sessionEpoch, backend, expires, env, grant);
    }

    static BridgeEndpoint parseBridgeRegisterResponse(String body, String expectedRequestId, FrontConfig cfg, AdmitResult admit, long nowMs) {
        JsonObject o = StrictJson.object(StrictJson.parse(body, 8 * 1024));
        StrictJson.checkKeys(o, REGISTER_RESPONSE_KEYS, Set.of("schema", "request_id", "ok", "reason"));
        if (!BRIDGE_REGISTER_RESPONSE_SCHEMA.equals(StrictJson.string(o, "schema"))) throw new FrontReject("bridge_schema");
        if (!expectedRequestId.equals(StrictJson.string(o, "request_id"))) throw new FrontReject("bridge_request_id_mismatch");
        boolean ok = StrictJson.booleanValue(o, "ok");
        String reason = StrictJson.string(o, "reason");
        if (!ok) throw new FrontReject("bridge_" + safeToken(reason));
        for (String key : Set.of("bridge_id", "node_id", "connection_id", "grant_id", "endpoint", "expires_at_ms")) {
            if (!o.has(key)) throw new FrontReject("bridge_field_missing");
        }
        String bridgeId = StrictJson.string(o, "bridge_id");
        String nodeId = StrictJson.string(o, "node_id");
        String connectionId = StrictJson.string(o, "connection_id");
        String grantId = StrictJson.string(o, "grant_id");
        String endpointText = StrictJson.string(o, "endpoint");
        long expires = StrictJson.longValue(o, "expires_at_ms");
        if (!cfg.bridgeId.equals(bridgeId) || !admit.ownerNode().equals(nodeId) || !admit.grant().grantId().equals(grantId)) {
            throw new FrontReject("bridge_response_binding_mismatch");
        }
        if (!isLowerHex(connectionId, 16) || expires <= nowMs) throw new FrontReject("bridge_response_invalid");
        HostPort endpoint = HostPort.parseLoopback(endpointText);
        return new BridgeEndpoint(expectedRequestId, bridgeId, nodeId, connectionId, grantId, endpointText, endpoint, expires);
    }

    private static Envelope parseEnvelope(JsonObject o) {
        StrictJson.checkKeys(o, ENVELOPE_KEYS, ENVELOPE_KEYS);
        String schema = StrictJson.string(o, "schema");
        if (!SELECTION_GRANT_SCHEMA.equals(schema)) throw new FrontReject("grant_schema");
        String payloadB64 = StrictJson.string(o, "payload_b64");
        String keyId = StrictJson.string(o, "key_id");
        String signatureB64 = StrictJson.string(o, "signature_b64");
        if (!isLowerHex(keyId, 32)) throw new FrontReject("grant_key_id");
        byte[] payload = decodeB64Strict(payloadB64);
        byte[] signature = decodeB64Strict(signatureB64);
        if (signature.length != 64) throw new FrontReject("grant_signature_shape");
        return new Envelope(schema, payloadB64, keyId, signatureB64);
    }

    static Grant parseGrant(String payloadB64, long nowMs) {
        byte[] raw = decodeB64Strict(payloadB64);
        JsonObject o;
        try { o = StrictJson.object(StrictJson.parse(new String(raw, java.nio.charset.StandardCharsets.UTF_8), 8 * 1024)); }
        catch (FrontReject e) { throw new FrontReject("grant_payload_json"); }
        StrictJson.checkKeys(o, GRANT_KEYS, GRANT_KEYS);
        Anchor anchor = parseAnchor(StrictJson.objectField(o, "global_anchor"));
        Grant g = new Grant(StrictJson.string(o, "grant_id"), StrictJson.string(o, "player_uuid"), StrictJson.string(o, "entry_world"),
                StrictJson.string(o, "pr_a_world"), StrictJson.longValue(o, "mapping_revision"), StrictJson.string(o, "mode"),
                StrictJson.string(o, "owner_node"), StrictJson.string(o, "unit_id"), StrictJson.string(o, "backend_server"),
                StrictJson.longValue(o, "ownership_epoch"), StrictJson.longValue(o, "authority_version"), StrictJson.longValue(o, "route_version"),
                StrictJson.longValue(o, "session_epoch"), StrictJson.string(o, "ingress_endpoint_id"), StrictJson.string(o, "nonce"),
                StrictJson.string(o, "control_epoch"), StrictJson.longValue(o, "revision"), anchor,
                StrictJson.longValue(o, "issued_at_ms"), StrictJson.longValue(o, "expires_at_ms"));
        if (!isLowerHex(g.grantId(), 16) || !isLowerHex(g.nonce(), 16) || !isLowerHex(g.controlEpoch(), 16)
                || !canonicalUuid(g.playerUuid()) || !MODE_UNITIZED.equals(g.mode()) || g.mappingRevision() <= 0 || g.ownershipEpoch() <= 0
                || g.authorityVersion() <= 0 || g.routeVersion() <= 0 || g.revision() <= 0 || g.issuedAtMs() <= 0
                || g.issuedAtMs() > nowMs + 2000 || g.expiresAtMs() <= g.issuedAtMs() || g.expiresAtMs() - g.issuedAtMs() > 5000
                || !validIdentifier(g.ownerNode()) || !validIdentifier(g.unitId()) || !validIdentifier(g.ingressEndpointId())
                || !validIdentifier(g.anchor().ownerNode()) || g.anchor().ownerEpoch() <= 0
                || g.anchor().leaseTerm() <= 0 || g.anchor().leaseExpiresAtMs() < g.expiresAtMs()) {
            throw new FrontReject("grant_payload_invalid");
        }
        HostPort.parseLoopback(g.backendServer());
        return g;
    }

    private static Anchor parseAnchor(JsonObject o) {
        StrictJson.checkKeys(o, ANCHOR_KEYS, ANCHOR_KEYS);
        return new Anchor(StrictJson.string(o, "owner_node"), StrictJson.longValue(o, "owner_epoch"),
                StrictJson.longValue(o, "lease_term"), StrictJson.longValue(o, "lease_expires_at_ms"));
    }

    private static JsonObject envelopeJson(Envelope env) {
        JsonObject o = new JsonObject();
        o.addProperty("schema", env.schema());
        o.addProperty("payload_b64", env.payloadB64());
        o.addProperty("key_id", env.keyId());
        o.addProperty("signature_b64", env.signatureB64());
        return o;
    }

    static byte[] decodeB64Strict(String value) {
        if (value == null || value.isEmpty()) throw new FrontReject("base64_empty");
        byte[] raw;
        try { raw = Base64.getDecoder().decode(value); } catch (IllegalArgumentException e) { throw new FrontReject("base64_invalid"); }
        if (!Base64.getEncoder().encodeToString(raw).equals(value)) throw new FrontReject("base64_not_canonical");
        return raw;
    }

    static boolean isLowerHex(String value, int bytes) {
        if (value == null || value.length() != bytes * 2) return false;
        for (int i = 0; i < value.length(); i++) {
            char c = value.charAt(i);
            if (!((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f'))) return false;
        }
        return true;
    }

    static boolean canonicalUuid(String value) {
        if (value == null || !value.equals(value.toLowerCase())) return false;
        try { return UUID.fromString(value).toString().equals(value); } catch (Exception e) { return false; }
    }

    private static boolean validIdentifier(String value) {
        return value != null && value.matches("[A-Za-z0-9._:-]{1,128}");
    }

    private static String safeToken(String value) {
        if (value == null) return "unknown";
        return value.matches("[A-Za-z0-9._:-]{1,64}") ? value : "invalid";
    }
}
