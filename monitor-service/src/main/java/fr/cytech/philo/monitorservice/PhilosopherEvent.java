package fr.cytech.philo.monitorservice;

public class PhilosopherEvent {
    private String philosopherId;
    private String state;
    private long logicalClock;

    public PhilosopherEvent() {}

    public PhilosopherEvent(String philosopherId, String state, long logicalClock) {
        this.philosopherId = philosopherId;
        this.state = state;
        this.logicalClock = logicalClock;
    }

    public String getPhilosopherId() {
        return philosopherId;
    }

    public void setPhilosopherId(String philosopherId) {
        this.philosopherId = philosopherId;
    }

    public String getState() {
        return state;
    }

    public void setState(String state) {
        this.state = state;
    }

    public long getLogicalClock() {
        return logicalClock;
    }

    public void setLogicalClock(long logicalClock) {
        this.logicalClock = logicalClock;
    }
}
