package fr.cytech.philo.philosopherservice;

import io.github.resilience4j.circuitbreaker.CallNotPermittedException;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerRegistry;
import io.github.resilience4j.retry.Retry;
import io.github.resilience4j.retry.RetryRegistry;
import io.github.resilience4j.timelimiter.TimeLimiter;
import io.github.resilience4j.timelimiter.TimeLimiterRegistry;
import jakarta.annotation.PreDestroy;
import org.springframework.boot.web.client.RestTemplateBuilder;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeoutException;

/**
 * HTTP/REST P2P client with Resilience4j (CircuitBreaker, TimeLimiter, Retry, Fallback)
 * isolated strictly per fork-sharing neighbor (peer-P0..peer-P4).
 */
@Service
public class PhilosopherClient {

    private static final String PEER_CONFIG_NAME = "peerService";
    private static final long FALLBACK_LOG_THROTTLE_MS = 10_000L;

    private final RestTemplate restTemplate;
    private final CircuitBreakerRegistry circuitBreakerRegistry;
    private final TimeLimiterRegistry timeLimiterRegistry;
    private final RetryRegistry retryRegistry;

    private final ExecutorService httpExecutor = Executors.newFixedThreadPool(4, runnable -> {
        Thread thread = new Thread(runnable, "philo-http-client");
        thread.setDaemon(true);
        return thread;
    });

    // Throttles fallback log messages per (peer, operation) to prevent log spam
    private final Map<String, Long> lastFallbackLogTime = new ConcurrentHashMap<>();

    public PhilosopherClient(CircuitBreakerRegistry circuitBreakerRegistry,
                             TimeLimiterRegistry timeLimiterRegistry,
                             RetryRegistry retryRegistry) {
        this.circuitBreakerRegistry = circuitBreakerRegistry;
        this.timeLimiterRegistry = timeLimiterRegistry;
        this.retryRegistry = retryRegistry;
        this.restTemplate = new RestTemplateBuilder()
                .setConnectTimeout(Duration.ofSeconds(1))
                .setReadTimeout(Duration.ofMillis(1500))
                .build();
    }

    /**
     * Sends a fork request to a specific fork-sharing neighbor.
     * Protected by per-neighbor CircuitBreaker + Retry + TimeLimiter.
     *
     * @return true if the neighbor acknowledged the request, false if fallback was triggered.
     */
    public boolean sendRequest(String targetPeerId,
                               int port,
                               String requesterId,
                               int requesterIndex,
                               long timestamp,
                               int forkId) {
        String url = "http://localhost:" + port + "/api/philosopher/request"
                + "?requesterId=" + requesterId
                + "&requesterIndex=" + requesterIndex
                + "&timestamp=" + timestamp
                + "&forkId=" + forkId;
        return executePeerCall(targetPeerId, "request(F" + forkId + ")", url, true);
    }

    /**
     * Transfers a fork token to a specific fork-sharing neighbor.
     * Protected by per-neighbor CircuitBreaker + TimeLimiter (no blind retry on timeout to avoid duplicate sends).
     *
     * @return true if the neighbor acknowledged receipt of the token, false if fallback was triggered.
     */
    public boolean sendToken(String targetPeerId,
                             int port,
                             int forkId,
                             String senderId,
                             long timestamp) {
        String url = "http://localhost:" + port + "/api/philosopher/token"
                + "?forkId=" + forkId
                + "&senderId=" + senderId
                + "&timestamp=" + timestamp;
        return executePeerCall(targetPeerId, "token(F" + forkId + ")", url, false);
    }

    private boolean executePeerCall(String targetPeerId, String operation, String url, boolean withRetry) {
        String instanceName = "peer-" + targetPeerId;
        CircuitBreaker circuitBreaker = getCircuitBreaker(instanceName);
        TimeLimiter timeLimiter = getTimeLimiter(instanceName);

        Callable<Boolean> timeLimitedCall = TimeLimiter.decorateFutureSupplier(
                timeLimiter,
                () -> httpExecutor.submit(() -> {
                    restTemplate.postForObject(url, null, Void.class);
                    return Boolean.TRUE;
                })
        );

        Callable<Boolean> innerCall = withRetry
                ? Retry.decorateCallable(getRetry(instanceName), timeLimitedCall)
                : timeLimitedCall;

        Callable<Boolean> protectedCall = CircuitBreaker.decorateCallable(circuitBreaker, innerCall);

        try {
            Boolean delivered = protectedCall.call();
            if (Boolean.TRUE.equals(delivered)) {
                clearFallbackNotice(targetPeerId, operation);
                return true;
            }
            return false;
        } catch (Throwable t) {
            return fallbackPeerCall(targetPeerId, operation, circuitBreaker, t);
        }
    }

    private boolean fallbackPeerCall(String targetPeerId,
                                     String operation,
                                     CircuitBreaker circuitBreaker,
                                     Throwable cause) {
        String key = targetPeerId + ":" + operation;
        long now = System.currentTimeMillis();
        Long previous = lastFallbackLogTime.get(key);
        if (previous == null || (now - previous) >= FALLBACK_LOG_THROTTLE_MS) {
            lastFallbackLogTime.put(key, now);
            String reason = summarizeCause(cause);
            System.err.println("[Resilience4j][" + circuitBreaker.getName()
                    + " state=" + circuitBreaker.getState() + "] Fallback on "
                    + operation + " -> " + targetPeerId + " (" + reason + ")");
        }
        return false;
    }

    private void clearFallbackNotice(String targetPeerId, String operation) {
        String key = targetPeerId + ":" + operation;
        if (lastFallbackLogTime.remove(key) != null) {
            System.out.println("[Resilience4j][peer-" + targetPeerId + "] Restored " + operation + " -> " + targetPeerId);
        }
    }

    private CircuitBreaker getCircuitBreaker(String instanceName) {
        if (circuitBreakerRegistry.getConfiguration(PEER_CONFIG_NAME).isPresent()) {
            return circuitBreakerRegistry.circuitBreaker(instanceName, PEER_CONFIG_NAME);
        }
        return circuitBreakerRegistry.circuitBreaker(instanceName);
    }

    private TimeLimiter getTimeLimiter(String instanceName) {
        if (timeLimiterRegistry.getConfiguration(PEER_CONFIG_NAME).isPresent()) {
            return timeLimiterRegistry.timeLimiter(instanceName, PEER_CONFIG_NAME);
        }
        return timeLimiterRegistry.timeLimiter(instanceName);
    }

    private Retry getRetry(String instanceName) {
        if (retryRegistry.getConfiguration(PEER_CONFIG_NAME).isPresent()) {
            return retryRegistry.retry(instanceName, PEER_CONFIG_NAME);
        }
        return retryRegistry.retry(instanceName);
    }

    private String summarizeCause(Throwable t) {
        if (t instanceof CallNotPermittedException) {
            return "CircuitBreaker OPEN";
        }
        if (t instanceof TimeoutException) {
            return "TimeLimiter timeout";
        }
        Throwable root = t;
        while (root.getCause() != null && root.getCause() != root) {
            root = root.getCause();
        }
        return root.getClass().getSimpleName() + ": " + root.getMessage();
    }

    @PreDestroy
    public void shutdown() {
        httpExecutor.shutdownNow();
    }
}
