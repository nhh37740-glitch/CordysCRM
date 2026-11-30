package cn.cordys.crm.ai.rag;

/**
 * Hybrid RAG retrieval hit ranked by Reciprocal Rank Fusion (RRF).
 */
public record RetrievedSnippet(
        String docId,
        String title,
        String sourceType,
        String snippet,
        double rrfScore,
        double lexicalScore,
        double vectorScore
) {
}
