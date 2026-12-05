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

    private final AtomicLong logicalClock = new AtomicLong(0);
    private final RestTemplate restTemplate = new RestTemplate();
    private final Random random = new Random();

    @Override
    public void run(String... args) throws Exception {
        new Thread(this::philosopherLoop).start();
    }

    private void philosopherLoop() {
        while (true) {
            try {
                // THINKING
                sendEvent("THINKING");
                Thread.sleep(random.nextInt(2000, 5000));

                // HUNGRY
                sendEvent("HUNGRY");
                Thread.sleep(random.nextInt(500, 1000));

                // EATING
                sendEvent("EATING");
                Thread.sleep(random.nextInt(2000, 5000));

                // DONE
                sendEvent("DONE");
                Thread.sleep(500);

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                System.err.println("Error sending event for " + philosopherId + ": " + e.getMessage());
                try {
                    Thread.sleep(2000); // Wait before retry
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    private void sendEvent(String state) {
        long clock = logicalClock.incrementAndGet();
        PhilosopherEvent event = new PhilosopherEvent(philosopherId, state, clock);
        try {
            restTemplate.postForObject(monitorUrl, event, Void.class);
        } catch (Exception e) {
            System.err.println("Monitor unavailable for " + philosopherId + ": " + e.getMessage());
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
