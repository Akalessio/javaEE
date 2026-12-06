package fr.cytech.philo.philosopherservice;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.stereotype.Component;
import org.springframework.web.client.RestTemplate;

import java.util.Random;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class PhilosopherRunner implements CommandLineRunner {

    @Value("${philosopher.id}")
    private String philosopherId;

    @Value("${monitor.url}")
    private String monitorUrl;

    @Value("${philosopher.index}")
    private int philosopherIndex;

    @Value("${supervisor.url}")
    private String supervisorUrl;

    private final AtomicLong logicalClock = new AtomicLong(0);
    private final RestTemplate restTemplate = new RestTemplate();
    private final Random random = new Random();

    @Override
    public void run(String... args) throws Exception {
        System.out.println("Starting Philosopher " + philosopherId + " (Index " + philosopherIndex + ")");
        new Thread(this::philosopherLoop).start();
    }

    private void philosopherLoop() {
        int leftFork = philosopherIndex;
        int rightFork = (philosopherIndex + 1) % 5;

        while (true) {
            try {
                // THINKING
                updateState("THINKING");
                Thread.sleep(random.nextInt(2000, 5000));

                // HUNGRY
                updateState("HUNGRY");
                
                while (!requestPairForks(leftFork, rightFork)) {
                    Thread.sleep(500);
                }
                System.out.println(philosopherId + " got forks " + leftFork + " and " + rightFork);

                // EATING
                updateState("EATING");
                Thread.sleep(random.nextInt(2000, 5000));

                // DONE
                releaseFork(leftFork);
                releaseFork(rightFork);
                updateState("DONE");
                notifySupervisorDone();
                
                Thread.sleep(2000); // Wait before next cycle or finish

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                System.err.println("Error for " + philosopherId + ": " + e.getMessage());
                try { Thread.sleep(2000); } catch (InterruptedException ex) { break; }
            }
        }
    }

    private boolean requestFork(int forkId) {
        try {
            String url = supervisorUrl + "/request/" + forkId + "?philosopherId=" + philosopherId;
            return Boolean.TRUE.equals(restTemplate.postForObject(url, null, Boolean.class));
        } catch (Exception e) {
            return false;
        }
    }

    private boolean requestPairForks(int leftFork, int rightFork) {
        try {
            String url = supervisorUrl + "/request/pair?leftFork=" + leftFork + "&rightFork=" + rightFork + "&philosopherId=" + philosopherId;
            return Boolean.TRUE.equals(restTemplate.postForObject(url, null, Boolean.class));
        } catch (Exception e) {
            return false;
        }
    }

    private void releaseFork(int forkId) {
        try {
            String url = supervisorUrl + "/release/" + forkId + "?philosopherId=" + philosopherId;
            restTemplate.postForObject(url, null, Void.class);
        } catch (Exception e) {
            System.err.println("Failed to release fork " + forkId);
        }
    }

    private void notifySupervisorDone() {
        try {
            String url = supervisorUrl + "/done?philosopherId=" + philosopherId;
            restTemplate.postForObject(url, null, Void.class);
        } catch (Exception e) {
            // Ignored
        }
    }

    private void updateState(String state) {
        System.out.println(philosopherId + " is now " + state);
        sendEvent(state);
    }

    private void sendEvent(String state) {
        long clock = logicalClock.incrementAndGet();
        PhilosopherEvent event = new PhilosopherEvent(philosopherId, state, clock);
        try {
            restTemplate.postForObject(monitorUrl, event, Void.class);
        } catch (Exception e) {
            // Monitor unavailable
        }
    }

    public static class PhilosopherEvent {
        private String philosopherId;
        private String state;
        private long logicalClock;

        public PhilosopherEvent() {}

        public PhilosopherEvent(String philosopherId, String state, long logicalClock) {
            this.philosopherId = philosopherId;
            this.state = state;
            this.logicalClock = logicalClock;
        }

        public String getPhilosopherId() { return philosopherId; }
        public void setPhilosopherId(String philosopherId) { this.philosopherId = philosopherId; }
        public String getState() { return state; }
        public void setState(String state) { this.state = state; }
        public long getLogicalClock() { return logicalClock; }
        public void setLogicalClock(long logicalClock) { this.logicalClock = logicalClock; }
    }
}
