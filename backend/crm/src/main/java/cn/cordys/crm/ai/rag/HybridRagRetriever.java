package cn.cordys.crm.ai.rag;

import org.apache.commons.lang3.StringUtils;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Combines lexical keyword overlap and lightweight dense vector similarity
 * using Reciprocal Rank Fusion (RRF, k = 60).
 */
@Component
public class HybridRagRetriever {

    private static final double RRF_K = 60.0;
    private static final int CANDIDATE_FETCH_LIMIT = 200;

    private final KnowledgeDocRepository repository;
    private final TextEmbeddingVectorizer vectorizer;

    public HybridRagRetriever(KnowledgeDocRepository repository, TextEmbeddingVectorizer vectorizer) {
        this.repository = repository;
        this.vectorizer = vectorizer;
    }

    public List<RetrievedSnippet> retrieve(String organizationId, String query, int topK) {
        if (StringUtils.isBlank(query) || topK <= 0) {
            return List.of();
        }

        Map<String, KnowledgeDocument> candidateMap = new LinkedHashMap<>();
        for (KnowledgeDocument doc : repository.searchLexical(organizationId, query, CANDIDATE_FETCH_LIMIT)) {
            candidateMap.put(doc.getId(), doc);
        }
        for (KnowledgeDocument doc : repository.findByOrganization(organizationId, CANDIDATE_FETCH_LIMIT)) {
            candidateMap.putIfAbsent(doc.getId(), doc);
        }
        if (candidateMap.isEmpty()) {
            return List.of();
        }

        Set<String> queryTokens = vectorizer.tokenSet(query);
        float[] queryVec = vectorizer.embed(query);

        List<ScoredDoc> scoredDocs = new ArrayList<>(candidateMap.size());
        for (KnowledgeDocument doc : candidateMap.values()) {
            double lexical = computeLexicalScore(queryTokens, doc);
            float[] docVec = vectorizer.fromJson(doc.getEmbeddingJson());
            double vector = vectorizer.cosineSimilarity(queryVec, docVec);
            scoredDocs.add(new ScoredDoc(doc, lexical, vector));
        }

        List<ScoredDoc> byLexical = scoredDocs.stream()
                .filter(d -> d.lexicalScore > 0.0)
                .sorted(Comparator.comparingDouble((ScoredDoc d) -> d.lexicalScore).reversed())
                .toList();
        List<ScoredDoc> byVector = scoredDocs.stream()
                .filter(d -> d.vectorScore > 0.0)
                .sorted(Comparator.comparingDouble((ScoredDoc d) -> d.vectorScore).reversed())
                .toList();

        Map<String, Integer> lexicalRanks = toRankMap(byLexical);
        Map<String, Integer> vectorRanks = toRankMap(byVector);

        List<RetrievedSnippet> ranked = new ArrayList<>();
        for (ScoredDoc sd : scoredDocs) {
            String id = sd.doc.getId();
            double rrf = 0.0;
            Integer lexRank = lexicalRanks.get(id);
            if (lexRank != null) {
                rrf += 1.0 / (RRF_K + lexRank);
            }
            Integer vecRank = vectorRanks.get(id);
            if (vecRank != null) {
                rrf += 1.0 / (RRF_K + vecRank);
            }
            if (rrf > 0.0) {
                ranked.add(new RetrievedSnippet(
                        id,
                        sd.doc.getTitle(),
                        sd.doc.getSourceType(),
                        StringUtils.abbreviate(sd.doc.getContent(), 240),
                        rrf,
                        sd.lexicalScore,
                        sd.vectorScore
                ));
            }
        }

        return ranked.stream()
                .sorted(Comparator.comparingDouble(RetrievedSnippet::rrfScore).reversed())
                .limit(topK)
                .toList();
    }

    private double computeLexicalScore(Set<String> queryTokens, KnowledgeDocument doc) {
        if (queryTokens.isEmpty()) {
            return 0.0;
        }
        String merged = StringUtils.defaultString(doc.getTitle()) + " "
                + StringUtils.defaultString(doc.getKeywords()) + " "
                + StringUtils.defaultString(doc.getContent());
        Set<String> docTokens = vectorizer.tokenSet(merged);
        if (docTokens.isEmpty()) {
            return 0.0;
        }
        int hits = 0;
        for (String qt : queryTokens) {
            if (docTokens.contains(qt)) {
                hits++;
            }
        }
        return (double) hits / queryTokens.size();
    }

    private static Map<String, Integer> toRankMap(List<ScoredDoc> ordered) {
        Map<String, Integer> ranks = new HashMap<>(ordered.size());
        for (int i = 0; i < ordered.size(); i++) {
            ranks.put(ordered.get(i).doc.getId(), i + 1);
        }
        return ranks;
    }

    private record ScoredDoc(KnowledgeDocument doc, double lexicalScore, double vectorScore) {
    }
}
