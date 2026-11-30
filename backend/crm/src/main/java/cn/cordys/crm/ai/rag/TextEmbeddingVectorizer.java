package cn.cordys.crm.ai.rag;

import cn.cordys.common.util.JSON;
import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import java.util.LinkedHashSet;
import java.util.List;
import java.util.Locale;
import java.util.Set;

/**
 * Lightweight 128-dimensional L2-normalized hashing vectorizer supporting Chinese bi-grams
 * and ASCII tokens with zero external ML runtime or memory overhead.
 */
@Component
public class TextEmbeddingVectorizer {

    public static final int DIMENSIONS = 128;

    public float[] embed(String text) {
        float[] vec = new float[DIMENSIONS];
        if (StringUtils.isBlank(text)) {
            return vec;
        }
        List<String> tokens = tokenize(text);
        for (String token : tokens) {
            int hash = token.hashCode();
            int idx = Math.floorMod(hash, DIMENSIONS);
            float sign = ((hash >>> 16) & 1) == 0 ? 1.0f : -1.0f;
            vec[idx] += sign;
        }
        return normalize(vec);
    }

    public Set<String> tokenSet(String text) {
        return new LinkedHashSet<>(tokenize(text));
    }

    public double cosineSimilarity(float[] a, float[] b) {
        if (a == null || b == null || a.length != b.length) {
            return 0.0;
        }
        double dot = 0.0;
        for (int i = 0; i < a.length; i++) {
            dot += (double) a[i] * b[i];
        }
        return dot;
    }

    public String toJson(float[] vec) {
        return JSON.toJSONString(vec);
    }

    public float[] fromJson(String json) {
        if (StringUtils.isBlank(json)) {
            return new float[DIMENSIONS];
        }
        return JSON.parseObject(json, float[].class);
    }

    private static List<String> tokenize(String raw) {
        String normalized = raw.toLowerCase(Locale.ROOT).trim();
        List<String> tokens = new java.util.ArrayList<>();

        StringBuilder asciiWord = new StringBuilder();
        StringBuilder cjkSeq = new StringBuilder();

        for (int i = 0; i < normalized.length(); i++) {
            char ch = normalized.charAt(i);
            if (isAsciiWordChar(ch)) {
                flushCjk(cjkSeq, tokens);
                asciiWord.append(ch);
            } else if (isCjk(ch)) {
                flushAscii(asciiWord, tokens);
                cjkSeq.append(ch);
            } else {
                flushAscii(asciiWord, tokens);
                flushCjk(cjkSeq, tokens);
            }
        }
        flushAscii(asciiWord, tokens);
        flushCjk(cjkSeq, tokens);
        return tokens;
    }

    private static void flushAscii(StringBuilder sb, List<String> tokens) {
        if (!sb.isEmpty()) {
            tokens.add(sb.toString());
            sb.setLength(0);
        }
    }

    private static void flushCjk(StringBuilder sb, List<String> tokens) {
        if (sb.isEmpty()) {
            return;
        }
        String seq = sb.toString();
        for (int i = 0; i < seq.length(); i++) {
            tokens.add(seq.substring(i, i + 1));
            if (i + 1 < seq.length()) {
                tokens.add(seq.substring(i, i + 2));
            }
        }
        sb.setLength(0);
    }

    private static boolean isAsciiWordChar(char ch) {
        return (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') || ch == '_' || ch == '-';
    }

    private static boolean isCjk(char ch) {
        Character.UnicodeBlock block = Character.UnicodeBlock.of(ch);
        return block == Character.UnicodeBlock.CJK_UNIFIED_IDEOGRAPHS
                || block == Character.UnicodeBlock.CJK_UNIFIED_IDEOGRAPHS_EXTENSION_A
                || block == Character.UnicodeBlock.CJK_COMPATIBILITY_IDEOGRAPHS;
    }

    private static float[] normalize(float[] vec) {
        double normSq = 0.0;
        for (float v : vec) {
            normSq += (double) v * v;
        }
        if (normSq <= 0.0) {
            return vec;
        }
        float invNorm = (float) (1.0 / Math.sqrt(normSq));
        for (int i = 0; i < vec.length; i++) {
            vec[i] *= invNorm;
        }
        return vec;
    }
}
