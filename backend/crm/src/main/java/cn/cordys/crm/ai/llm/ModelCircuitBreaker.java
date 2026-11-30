package cn.cordys.crm.ai.llm;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Per-model three-state circuit breaker (CLOSED -> OPEN -> HALF_OPEN)
 * protecting the CRM backend against upstream 429 rate limits and slow/failing LLM endpoints.
 */
@Component
public class ModelCircuitBreaker {

    public enum State {
        CLOSED,
        OPEN,
        HALF_OPEN
    }

    private final int failureThreshold;
    private final long openDurationMs;
    private final Clock clock;
    private final Map<String, ModelHealth> states = new ConcurrentHashMap<>();

    @Autowired
    public ModelCircuitBreaker(AiCopilotProperties properties) {
        this(
                Math.max(1, properties.getFailureThreshold()),
                Duration.ofSeconds(Math.max(1L, properties.getOpenDurationSeconds())),
                Clock.systemUTC()
        );
    }

    public ModelCircuitBreaker(int failureThreshold, Duration openDuration, Clock clock) {
        this.failureThreshold = Math.max(1, failureThreshold);
        this.openDurationMs = Math.max(1L, openDuration.toMillis());
        this.clock = clock;
    }

    public boolean allowRequest(String model) {
        ModelHealth health = states.computeIfAbsent(model, k -> new ModelHealth());
        synchronized (health) {
            if (health.state == State.CLOSED) {
                return true;
            }
            if (health.state == State.OPEN) {
                if (clock.millis() >= health.openedAtMs + openDurationMs) {
                    health.state = State.HALF_OPEN;
                    return true;
                }
                return false;
            }
            // HALF_OPEN allows probe calls
            return true;
        }
    }

    public void recordSuccess(String model) {
        ModelHealth health = states.computeIfAbsent(model, k -> new ModelHealth());
        synchronized (health) {
            health.consecutiveFailures = 0;
            health.openedAtMs = 0L;
            health.state = State.CLOSED;
        }
    }

    public void recordFailure(String model) {
        ModelHealth health = states.computeIfAbsent(model, k -> new ModelHealth());
        synchronized (health) {
            if (health.state == State.HALF_OPEN) {
                health.state = State.OPEN;
                health.openedAtMs = clock.millis();
                health.consecutiveFailures = failureThreshold;
                return;
            }
            health.consecutiveFailures++;
            if (health.consecutiveFailures >= failureThreshold) {
                health.state = State.OPEN;
                health.openedAtMs = clock.millis();
            }
        }
    }

    public State getState(String model) {
        ModelHealth health = states.get(model);
        if (health == null) {
            return State.CLOSED;
        }
        synchronized (health) {
            if (health.state == State.OPEN && clock.millis() >= health.openedAtMs + openDurationMs) {
                return State.HALF_OPEN;
            }
            return health.state;
        }
    }

    public Map<String, String> snapshotStates() {
        Map<String, String> snapshot = new LinkedHashMap<>();
        for (String model : states.keySet()) {
            snapshot.put(model, getState(model).name());
        }
        return snapshot;
    }

    private static final class ModelHealth {
        private State state = State.CLOSED;
        private int consecutiveFailures = 0;
        private long openedAtMs = 0L;
    }
}
