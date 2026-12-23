package mc.weavery.loom.velocityfront;

import java.io.ByteArrayInputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyFactory;
import java.security.PrivateKey;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.security.cert.X509Certificate;
import java.security.spec.PKCS8EncodedKeySpec;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

final class Pem {
    private Pem() {}

    static List<X509Certificate> readCertificates(Path path) throws Exception {
        List<X509Certificate> result = new ArrayList<>();
        CertificateFactory factory = CertificateFactory.getInstance("X.509");
        for (PemBlock block : blocks(Files.readString(path, StandardCharsets.US_ASCII))) {
            if (!"CERTIFICATE".equals(block.label)) continue;
            byte[] der = decode(block.body);
            Certificate cert = factory.generateCertificate(new ByteArrayInputStream(der));
            if (!(cert instanceof X509Certificate x509)) throw new FrontReject("invalid_certificate");
            result.add(x509);
        }
        if (result.isEmpty()) throw new FrontReject("certificate_missing");
        return result;
    }

    static PrivateKey readPrivateKey(Path path) throws Exception {
        for (PemBlock block : blocks(Files.readString(path, StandardCharsets.US_ASCII))) {
            if (!block.label.endsWith("PRIVATE KEY")) continue;
            byte[] der = decode(block.body);
            if ("EC PRIVATE KEY".equals(block.label)) {
                der = ecSec1ToPkcs8(der);
            } else if (!"PRIVATE KEY".equals(block.label)) {
                throw new FrontReject("pkcs8_or_sec1_private_key_required");
            }
            PKCS8EncodedKeySpec spec = new PKCS8EncodedKeySpec(der);
            for (String algorithm : new String[]{"EC", "RSA", "Ed25519"}) {
                try {
                    return KeyFactory.getInstance(algorithm).generatePrivate(spec);
                } catch (Exception ignored) {
                }
            }
            throw new FrontReject("unsupported_private_key");
        }
        throw new FrontReject("private_key_missing");
    }

    /** Convert SEC1 ECPrivateKey (the launcher's EC PRIVATE KEY PEM) into PKCS#8 for JCA. */
    private static byte[] ecSec1ToPkcs8(byte[] sec1) {
        Der outer = der(sec1, new int[]{0});
        if (outer.tag != 0x30) throw new FrontReject("ec_key_invalid");
        int pos = outer.start;
        byte[] curveOid = null;
        while (pos < outer.end) {
            Der child = der(sec1, new int[]{pos});
            pos = child.next;
            if (child.tag == 0xA0) {
                Der oid = der(sec1, new int[]{child.start});
                if (oid.tag != 0x06 || oid.next != child.end) throw new FrontReject("ec_key_invalid");
                // Keep the complete OID TLV (tag+length+content); the [0] value is that TLV.
                curveOid = java.util.Arrays.copyOfRange(sec1, child.start, child.end);
            }
        }
        if (curveOid == null) throw new FrontReject("ec_key_curve_missing");
        byte[] ecOid = new byte[]{0x06, 0x07, 0x2a, (byte) 0x86, 0x48, (byte) 0xce, 0x3d, 0x02, 0x01};
        byte[] alg = derSequence(concat(ecOid, curveOid));
        byte[] inner = derOctet(sec1);
        return derSequence(concat(new byte[]{0x02, 0x01, 0x00}, alg, inner));
    }

    private static Der der(byte[] data, int[] position) {
        int start = position[0];
        if (start + 2 > data.length) throw new FrontReject("ec_key_invalid");
        int tag = data[start] & 0xff;
        int lenByte = data[start + 1] & 0xff;
        int length; int valueStart;
        if (lenByte < 0x80) {
            length = lenByte; valueStart = start + 2;
        } else {
            int count = lenByte & 0x7f;
            if (count == 0 || count > 4 || start + 2 + count > data.length) throw new FrontReject("ec_key_invalid");
            length = 0;
            for (int i = 0; i < count; i++) length = (length << 8) | (data[start + 2 + i] & 0xff);
            valueStart = start + 2 + count;
        }
        int end = valueStart + length;
        if (end > data.length) throw new FrontReject("ec_key_invalid");
        position[0] = end;
        return new Der(tag, valueStart, end, end);
    }

    private static byte[] derSequence(byte[] body) { return tlv(0x30, body); }
    private static byte[] derOctet(byte[] body) { return tlv(0x04, body); }
    private static byte[] tlv(int tag, byte[] body) {
        byte[] len;
        if (body.length < 0x80) len = new byte[]{(byte) body.length};
        else if (body.length <= 0xff) len = new byte[]{(byte) 0x81, (byte) body.length};
        else if (body.length <= 0xffff) len = new byte[]{(byte) 0x82, (byte) (body.length >> 8), (byte) body.length};
        else len = new byte[]{(byte) 0x83, (byte) (body.length >> 16), (byte) (body.length >> 8), (byte) body.length};
        return concat(new byte[]{(byte) tag}, len, body);
    }
    private static byte[] concat(byte[]... parts) {
        int n = 0; for (byte[] p : parts) n += p.length;
        byte[] result = new byte[n]; int pos = 0;
        for (byte[] p : parts) { System.arraycopy(p, 0, result, pos, p.length); pos += p.length; }
        return result;
    }
    private record Der(int tag, int start, int end, int next) {}

    private static byte[] decode(String body) {
        try {
            return Base64.getDecoder().decode(body.replaceAll("\\s", ""));
        } catch (IllegalArgumentException e) {
            throw new FrontReject("invalid_pem_".concat("body"));
        }
    }

    private static List<PemBlock> blocks(String text) {
        List<PemBlock> result = new ArrayList<>();
        String[] lines = text.split("\\R");
        String label = null;
        StringBuilder body = new StringBuilder();
        for (String line : lines) {
            String trimmed = line.trim();
            if (trimmed.startsWith("-----BEGIN ") && trimmed.endsWith("-----")) {
                if (label != null) throw new FrontReject("pem_nested");
                label = trimmed.substring(11, trimmed.length() - 5);
                body.setLength(0);
            } else if (trimmed.startsWith("-----END ") && trimmed.endsWith("-----")) {
                String end = trimmed.substring(9, trimmed.length() - 5);
                if (label == null || !label.equals(end)) throw new FrontReject("pem_mismatch");
                result.add(new PemBlock(label, body.toString()));
                label = null;
            } else if (label != null) {
                body.append(trimmed);
            } else if (!trimmed.isEmpty()) {
                throw new FrontReject("pem_invalid");
            }
        }
        if (label != null) throw new FrontReject("pem_unterminated");
        return result;
    }

    private record PemBlock(String label, String body) {}
}
