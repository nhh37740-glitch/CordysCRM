package cn.cordys.common.concurrency;

import cn.cordys.common.exception.GenericException;
import cn.cordys.common.response.result.CrmHttpResultCode;
import org.springframework.stereotype.Component;
import org.springframework.util.CollectionUtils;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Coordinates atomic Redis Lua resource pre-claims with per-user Redisson quota locks
 * to eliminate hot-row DB contention and quota TOCTOU races during concurrent pool picks.
 */
@Component
public class PoolPickConcurrencyGuard {

    private static final String CLAIM_KEY_PREFIX = "crm:pool:claim:";
    private static final String USER_LOCK_PREFIX = "crm:pool:user-quota-lock:";
    private static final Duration CLAIM_TTL = Duration.ofSeconds(15);
    private static final Duration POST_COMMIT_GUARD_TTL = Duration.ofSeconds(5);
    private static final Duration USER_LOCK_WAIT = Duration.ofSeconds(3);
    private static final Duration USER_LOCK_LEASE = Duration.ofSeconds(10);

    private final PoolClaimStore poolClaimStore;

    public PoolPickConcurrencyGuard(PoolClaimStore poolClaimStore) {
        this.poolClaimStore = poolClaimStore;
    }

    public void executeSinglePick(String resourceType, String orgId, String userId, String resourceId, Runnable action) {
        String claimKey = buildClaimKey(resourceType, orgId, resourceId);
        String token = UUID.randomUUID().toString();
        if (!poolClaimStore.tryClaimResource(claimKey, token, CLAIM_TTL)) {
            throw new GenericException(CrmHttpResultCode.VALIDATE_FAILED,
                    "Resource is being claimed by another user");
        }

        boolean succeeded = false;
        try {
            String userLockKey = buildUserLockKey(resourceType, orgId, userId);
            poolClaimStore.executeWithUserLock(userLockKey, USER_LOCK_WAIT, USER_LOCK_LEASE, () -> {
                action.run();
                return null;
            });
            succeeded = true;
        } finally {
            if (succeeded) {
                poolClaimStore.shortenClaimTtl(claimKey, token, POST_COMMIT_GUARD_TTL);
            } else {
                poolClaimStore.releaseResourceClaim(claimKey, token);
            }
        }
    }

    public void executeBatchPick(String resourceType, String orgId, String userId, List<String> resourceIds, Runnable action) {
        if (CollectionUtils.isEmpty(resourceIds)) {
            action.run();
            return;
        }

        List<String> sortedDistinctIds = resourceIds.stream().distinct().sorted().toList();
        Map<String, String> acquiredClaims = new LinkedHashMap<>();
        String token = UUID.randomUUID().toString();

        for (String resourceId : sortedDistinctIds) {
            String claimKey = buildClaimKey(resourceType, orgId, resourceId);
            if (!poolClaimStore.tryClaimResource(claimKey, token, CLAIM_TTL)) {
                releaseAll(acquiredClaims);
                throw new GenericException(CrmHttpResultCode.VALIDATE_FAILED,
                        "One or more resources are being claimed by another user");
            }
            acquiredClaims.put(claimKey, token);
        }

        boolean succeeded = false;
        try {
            String userLockKey = buildUserLockKey(resourceType, orgId, userId);
            poolClaimStore.executeWithUserLock(userLockKey, USER_LOCK_WAIT, USER_LOCK_LEASE, () -> {
                action.run();
                return null;
            });
            succeeded = true;
        } finally {
            if (succeeded) {
                for (Map.Entry<String, String> entry : acquiredClaims.entrySet()) {
                    poolClaimStore.shortenClaimTtl(entry.getKey(), entry.getValue(), POST_COMMIT_GUARD_TTL);
                }
            } else {
                releaseAll(acquiredClaims);
            }
        }
    }

    private void releaseAll(Map<String, String> acquiredClaims) {
        List<Map.Entry<String, String>> entries = new ArrayList<>(acquiredClaims.entrySet());
        for (int i = entries.size() - 1; i >= 0; i--) {
            Map.Entry<String, String> entry = entries.get(i);
            poolClaimStore.releaseResourceClaim(entry.getKey(), entry.getValue());
        }
    }

    private static String buildClaimKey(String resourceType, String orgId, String resourceId) {
        return CLAIM_KEY_PREFIX + resourceType + ":" + orgId + ":" + resourceId;
    }

    private static String buildUserLockKey(String resourceType, String orgId, String userId) {
        return USER_LOCK_PREFIX + resourceType + ":" + orgId + ":" + userId;
    }
}
