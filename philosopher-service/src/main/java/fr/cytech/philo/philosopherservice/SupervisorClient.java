package fr.cytech.philo.philosopherservice;

import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import io.github.resilience4j.retry.annotation.Retry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestTemplate;

@Service
public class SupervisorClient {

    @Value("${supervisor.url}")
    private String supervisorUrl;

    private final RestTemplate restTemplate = new RestTemplate();

    @Retry(name = "supervisorService", fallbackMethod = "fallbackRequestPair")
    @CircuitBreaker(name = "supervisorService", fallbackMethod = "fallbackRequestPair")
    public boolean requestPairForks(int leftFork, int rightFork, String philosopherId) {
        String url = supervisorUrl + "/request/pair?leftFork=" + leftFork + "&rightFork=" + rightFork + "&philosopherId=" + philosopherId;
        return Boolean.TRUE.equals(restTemplate.postForObject(url, null, Boolean.class));
    }

    private boolean fallbackRequestPair(int leftFork, int rightFork, String philosopherId, Throwable t) {
        System.err.println("Fallback triggered for requestPairForks due to: " + t.getMessage());
        return false;
    }

    @Retry(name = "supervisorService")
    @CircuitBreaker(name = "supervisorService")
    public void releaseFork(int forkId, String philosopherId) {
        String url = supervisorUrl + "/release/" + forkId + "?philosopherId=" + philosopherId;
        restTemplate.postForObject(url, null, Void.class);
    }

    @Retry(name = "supervisorService")
    @CircuitBreaker(name = "supervisorService")
    public void notifyDone(String philosopherId) {
        String url = supervisorUrl + "/done?philosopherId=" + philosopherId;
        restTemplate.postForObject(url, null, Void.class);
    }
}
