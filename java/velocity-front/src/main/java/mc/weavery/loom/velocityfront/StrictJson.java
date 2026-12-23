package mc.weavery.loom.velocityfront;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonNull;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;
import com.google.gson.stream.JsonReader;
import com.google.gson.stream.JsonToken;

import java.io.IOException;
import java.io.StringReader;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.HashSet;
import java.util.Set;

/** Strict JSON helpers for the B front control and bridge APIs. */
final class StrictJson {
    private StrictJson() {}

    static JsonElement parse(String text, int maxBytes) {
        if (text == null) {
            throw new FrontReject("invalid_json");
        }
        if (text.getBytes(StandardCharsets.UTF_8).length > maxBytes) {
            throw new FrontReject("body_too_large");
        }
        try (JsonReader reader = new JsonReader(new StringReader(text))) {
            reader.setLenient(false);
            reader.setNestingLimit(32);
            JsonElement value = read(reader);
            if (reader.peek() != JsonToken.END_DOCUMENT) {
                throw new FrontReject("trailing_json");
            }
            return value;
        } catch (FrontReject e) {
            throw e;
        } catch (IOException | RuntimeException e) {
            throw new FrontReject("invalid_json");
        }
    }

    private static JsonElement read(JsonReader reader) throws IOException {
        JsonToken token = reader.peek();
        switch (token) {
            case BEGIN_OBJECT: {
                JsonObject object = new JsonObject();
                Set<String> seen = new HashSet<>();
                reader.beginObject();
                while (reader.hasNext()) {
                    String key = reader.nextName();
                    if (!seen.add(key)) {
                        throw new FrontReject("duplicate_json_key");
                    }
                    object.add(key, read(reader));
                }
                reader.endObject();
                return object;
            }
            case BEGIN_ARRAY: {
                JsonArray array = new JsonArray();
                reader.beginArray();
                while (reader.hasNext()) {
                    array.add(read(reader));
                }
                reader.endArray();
                return array;
            }
            case STRING:
                return new JsonPrimitive(reader.nextString());
            case NUMBER:
                return new JsonPrimitive(new BigDecimal(reader.nextString()));
            case BOOLEAN:
                return new JsonPrimitive(reader.nextBoolean());
            case NULL:
                reader.nextNull();
                return JsonNull.INSTANCE;
            default:
                throw new FrontReject("invalid_json");
        }
    }

    static JsonObject object(JsonElement value) {
        if (value == null || !value.isJsonObject()) {
            throw new FrontReject("invalid_json");
        }
        return value.getAsJsonObject();
    }

    static void checkKeys(JsonObject object, Set<String> allowed, Set<String> required) {
        for (String key : object.keySet()) {
            if (!allowed.contains(key)) {
                throw new FrontReject("unknown_json_field");
            }
        }
        for (String key : required) {
            if (!object.has(key)) {
                throw new FrontReject("missing_json_field");
            }
        }
    }

    static String string(JsonObject object, String key) {
        JsonElement value = object.get(key);
        if (value == null || !value.isJsonPrimitive() || !value.getAsJsonPrimitive().isString()) {
            throw new FrontReject("invalid_json_field");
        }
        return value.getAsString();
    }

    static long longValue(JsonObject object, String key) {
        JsonElement value = object.get(key);
        if (value == null || !value.isJsonPrimitive() || !value.getAsJsonPrimitive().isNumber()) {
            throw new FrontReject("invalid_json_field");
        }
        try {
            return value.getAsBigDecimal().longValueExact();
        } catch (RuntimeException e) {
            throw new FrontReject("invalid_json_field");
        }
    }

    static int intValue(JsonObject object, String key) {
        long value = longValue(object, key);
        if (value < Integer.MIN_VALUE || value > Integer.MAX_VALUE) {
            throw new FrontReject("invalid_json_field");
        }
        return (int) value;
    }

    static boolean booleanValue(JsonObject object, String key) {
        JsonElement value = object.get(key);
        if (value == null || !value.isJsonPrimitive() || !value.getAsJsonPrimitive().isBoolean()) {
            throw new FrontReject("invalid_json_field");
        }
        return value.getAsBoolean();
    }

    static JsonObject objectField(JsonObject object, String key) {
        JsonElement value = object.get(key);
        if (value == null || !value.isJsonObject()) {
            throw new FrontReject("invalid_json_field");
        }
        return value.getAsJsonObject();
    }
}
