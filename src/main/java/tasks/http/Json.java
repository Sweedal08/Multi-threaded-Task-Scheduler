package tasks.http;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Tiny JSON serializer + flat-object parser. Only supports what the dashboard
 * needs: objects, arrays, strings, numbers, booleans, null.
 */
public final class Json {

    private Json() {}

    // ---------- serialization ----------

    public static String stringify(Object o) {
        return value(o);
    }

    private static String value(Object o) {
        if (o == null) return "null";
        if (o instanceof String) return quote((String) o);
        if (o instanceof Number || o instanceof Boolean) return o.toString();
        if (o instanceof Map) {
            Map<?, ?> m = (Map<?, ?>) o;
            StringBuilder sb = new StringBuilder("{");
            int i = 0;
            for (Map.Entry<?, ?> e : m.entrySet()) {
                if (i++ > 0) sb.append(',');
                sb.append(quote(String.valueOf(e.getKey()))).append(':').append(value(e.getValue()));
            }
            return sb.append('}').toString();
        }
        if (o instanceof List) {
            List<?> l = (List<?>) o;
            StringBuilder sb = new StringBuilder("[");
            for (int i = 0; i < l.size(); i++) {
                if (i > 0) sb.append(',');
                sb.append(value(l.get(i)));
            }
            return sb.append(']').toString();
        }
        return quote(String.valueOf(o));
    }

    private static String quote(String s) {
        StringBuilder sb = new StringBuilder("\"");
        for (int i = 0; i < s.length(); i++) {
            char c = s.charAt(i);
            switch (c) {
                case '"': sb.append("\\\""); break;
                case '\\': sb.append("\\\\"); break;
                case '\n': sb.append("\\n"); break;
                case '\r': sb.append("\\r"); break;
                case '\t': sb.append("\\t"); break;
                default:
                    if (c < 0x20) sb.append(String.format("\\u%04x", (int) c));
                    else sb.append(c);
            }
        }
        return sb.append('"').toString();
    }

    // ---------- parsing (flat objects only) ----------

    public static Map<String, Object> parseObject(String s) {
        Map<String, Object> map = new LinkedHashMap<>();
        int[] pos = { skipWs(s, 0) };
        if (pos[0] >= s.length() || s.charAt(pos[0]) != '{') return map;
        pos[0] = skipWs(s, pos[0] + 1);
        while (pos[0] < s.length() && s.charAt(pos[0]) != '}') {
            pos[0] = skipWs(s, pos[0]);
            String key = readString(s, pos);
            pos[0] = skipWs(s, pos[0]);
            if (pos[0] < s.length() && s.charAt(pos[0]) == ':') pos[0]++;
            pos[0] = skipWs(s, pos[0]);
            Object val = readValue(s, pos);
            map.put(key, val);
            pos[0] = skipWs(s, pos[0]);
            if (pos[0] < s.length() && s.charAt(pos[0]) == ',') pos[0]++;
        }
        return map;
    }

    private static Object readValue(String s, int[] pos) {
        pos[0] = skipWs(s, pos[0]);
        if (pos[0] >= s.length()) return null;
        char c = s.charAt(pos[0]);
        if (c == '"') return readString(s, pos);
        if (c == 't' || c == 'f') {
            String word = s.substring(pos[0], Math.min(s.length(), pos[0] + 5)).toLowerCase();
            pos[0] += word.startsWith("true") ? 4 : 5;
            return word.startsWith("true") ? Boolean.TRUE : Boolean.FALSE;
        }
        if (c == 'n') {
            pos[0] += 4;
            return null;
        }
        int start = pos[0];
        while (pos[0] < s.length() && "0123456789.-+eE".indexOf(s.charAt(pos[0])) >= 0) pos[0]++;
        String num = s.substring(start, pos[0]);
        try {
            if (num.indexOf('.') < 0 && num.indexOf('e') < 0 && num.indexOf('E') < 0) {
                return Long.parseLong(num);
            }
            return Double.parseDouble(num);
        } catch (NumberFormatException e) {
            return num;
        }
    }

    private static String readString(String s, int[] pos) {
        pos[0] = skipWs(s, pos[0]);
        if (pos[0] >= s.length() || s.charAt(pos[0]) != '"') return "";
        StringBuilder sb = new StringBuilder();
        int i = pos[0] + 1;
        while (i < s.length()) {
            char c = s.charAt(i++);
            if (c == '"') {
                pos[0] = i;
                return sb.toString();
            }
            if (c == '\\' && i < s.length()) {
                char e = s.charAt(i++);
                switch (e) {
                    case 'n': sb.append('\n'); break;
                    case 'r': sb.append('\r'); break;
                    case 't': sb.append('\t'); break;
                    case 'b': sb.append('\b'); break;
                    case 'f': sb.append('\f'); break;
                    default: sb.append(e);
                }
            } else {
                sb.append(c);
            }
        }
        pos[0] = i;
        return sb.toString();
    }

    private static int skipWs(String s, int i) {
        while (i < s.length() && Character.isWhitespace(s.charAt(i))) i++;
        return i;
    }
}