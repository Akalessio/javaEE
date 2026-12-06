package fr.cytech.philo.philosopherservice;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.CommandLineRunner;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * Distributed Dining Philosophers (P0..P4) using the Chandy-Misra hygienic
 * token protocol combined with Lamport logical clocks.
 *
 * Guarantees:
 * - Mutual exclusion: each fork F0..F4 has exactly one unique token circulating
 *   strictly between the two neighbors sharing that fork.
 * - Deadlock-freedom: initial fork ownership forms an acyclic precedence graph
 *   (lower index holds the shared fork initially as DIRTY); eating turns a
 *   philosopher into a sink (both forks become DIRTY), preserving acyclicity.
 * - No ping-pong / livelock: a HUNGRY philosopher yields a DIRTY fork, never a
 *   CLEAN fork. A fork moves at most once between neighbors before a meal.
 * - Starvation-freedom & fairness: after eating, both forks are DIRTY and are
 *   immediately transferred to any requesting neighbor.
 */
@Component
public class PhilosopherRunner implements CommandLineRunner {

    public static final int NUM_PHILOSOPHERS = 5;

    private static final Map<String, Integer> PEER_PORTS = Map.of(
            "P0", 8081,
            "P1", 8083,
            "P2", 8084,
            "P3", 8085,
            "P4", 8086
    );

    @Value("${philosopher.id}")
    private String philosopherId;

    @Value("${monitor.url}")
    private String monitorUrl;

    @Value("${philosopher.index}")
    private int philosopherIndex;

    @Value("${philosopher.startup.delay.ms:2000}")
    private long startupDelay;

    @Value("${philosopher.autostart:true}")
    private boolean autostart;

    @Autowired(required = false)
    private KafkaTemplate<String, PhilosopherEvent> kafkaTemplate;

    @Autowired
    private PhilosopherClient philosopherClient;

    public enum State { THINKING, HUNGRY, EATING, DONE }

    private final AtomicLong logicalClock = new AtomicLong(0);
    private final AtomicInteger eatCount = new AtomicInteger(0);
    private final AtomicBoolean running = new AtomicBoolean(true);
    private final Random random = new Random();

    private final ReentrantLock lock = new ReentrantLock();
    private final Condition tokensChanged = lock.newCondition();

    private int leftFork;
    private int rightFork;
    private int leftNeighborIndex;
    private int rightNeighborIndex;

    private State currentState = State.THINKING;
    private long myRequestTimestamp = 0;

    // Per-fork state indexed by forkId (0..NUM_PHILOSOPHERS-1); only leftFork and rightFork are used locally
    private final boolean[] hasFork = new boolean[NUM_PHILOSOPHERS];
    private final boolean[] dirty = new boolean[NUM_PHILOSOPHERS];
    private final boolean[] pendingRequest = new boolean[NUM_PHILOSOPHERS];
    private final long[] pendingRequestTs = new long[NUM_PHILOSOPHERS];
    private final long[] lastServedRequestTs = new long[NUM_PHILOSOPHERS];
    private final boolean[] tokenInFlight = new boolean[NUM_PHILOSOPHERS];

    private Thread workerThread;

    @PostConstruct
    public void initProtocolState() {
        leftFork = Math.floorMod(philosopherIndex, NUM_PHILOSOPHERS);
        rightFork = Math.floorMod(philosopherIndex + 1, NUM_PHILOSOPHERS);
        leftNeighborIndex = Math.floorMod(philosopherIndex - 1, NUM_PHILOSOPHERS);
        rightNeighborIndex = Math.floorMod(philosopherIndex + 1, NUM_PHILOSOPHERS);

        lock.lock();
        try {
            for (int i = 0; i < NUM_PHILOSOPHERS; i++) {
                hasFork[i] = false;
                dirty[i] = false;
                pendingRequest[i] = false;
                pendingRequestTs[i] = 0;
                lastServedRequestTs[i] = 0;
                tokenInFlight[i] = false;
            }

            // Chandy-Misra acyclic initial ownership:
            // For each fork shared between two neighbors, the lower-index philosopher owns it initially (DIRTY).
            // F0 (P0,P4) -> P0 | F1 (P0,P1) -> P0 | F2 (P1,P2) -> P1 | F3 (P2,P3) -> P2 | F4 (P3,P4) -> P3
            if (philosopherIndex < leftNeighborIndex) {
                hasFork[leftFork] = true;
                dirty[leftFork] = true;
            }
            if (philosopherIndex < rightNeighborIndex) {
                hasFork[rightFork] = true;
                dirty[rightFork] = true;
            }
        } finally {
            lock.unlock();
        }
    }

    @Override
    public void run(String... args) {
        if (!autostart) {
            return;
        }
        workerThread = new Thread(this::philosopherLoop, "philosopher-" + philosopherId);
        workerThread.start();
    }

    @PreDestroy
    public void shutdown() {
        running.set(false);
        if (workerThread != null) {
            workerThread.interrupt();
        }
    }

    private void philosopherLoop() {
        try {
            long totalDelay = startupDelay + (philosopherIndex * 400L);
            System.out.println("[" + philosopherId + "] Initialized (leftFork=F" + leftFork + "/P" + leftNeighborIndex
                    + ", rightFork=F" + rightFork + "/P" + rightNeighborIndex
                    + ", initialForks=" + describeOwnedForks() + "). Waiting " + totalDelay + "ms...");
            Thread.sleep(totalDelay);
            System.out.println("[" + philosopherId + "] Starting Distributed Philosopher (Index " + philosopherIndex + ")");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }

        while (running.get()) {
            try {
                // 1. THINKING
                transitionAndPublish(State.THINKING);
                Thread.sleep(random.nextInt(1500, 3000));

                // 2. HUNGRY
                long reqTimestamp;
                lock.lock();
                try {
                    currentState = State.HUNGRY;
                    reqTimestamp = logicalClock.incrementAndGet();
                    myRequestTimestamp = reqTimestamp;
                } finally {
                    lock.unlock();
                }
                logAndSendEvent(State.HUNGRY.name(), reqTimestamp);

                // Acquire both fork tokens (Chandy-Misra + periodic re-request for fault tolerance)
                while (running.get()) {
                    boolean acquired = false;
                    boolean needLeft = false;
                    boolean needRight = false;

                    lock.lock();
                    try {
                        if (hasFork[leftFork] && hasFork[rightFork]) {
                            // Atomically enter EATING and mark both forks DIRTY so neighbors gain priority afterwards
                            currentState = State.EATING;
                            dirty[leftFork] = true;
                            dirty[rightFork] = true;
                            acquired = true;
                        } else {
                            needLeft = !hasFork[leftFork] && !tokenInFlight[leftFork];
                            needRight = !hasFork[rightFork] && !tokenInFlight[rightFork];
                        }
                    } finally {
                        lock.unlock();
                    }

                    if (acquired) {
                        break;
                    }

                    if (needLeft) {
                        requestForkFromNeighbor(leftFork, reqTimestamp);
                    }
                    if (needRight) {
                        requestForkFromNeighbor(rightFork, reqTimestamp);
                    }

                    lock.lock();
                    try {
                        if (!(hasFork[leftFork] && hasFork[rightFork])) {
                            tokensChanged.await(800, TimeUnit.MILLISECONDS);
                        }
                    } finally {
                        lock.unlock();
                    }
                }

                if (!running.get()) {
                    break;
                }

                // 3. EATING
                int mealNumber = eatCount.incrementAndGet();
                long eatingClock = logicalClock.incrementAndGet();
                System.out.println("[" + philosopherId + "] ACQUIRED both tokens (F" + leftFork + ", F" + rightFork
                        + ") -> EATING (meal #" + mealNumber + ")");
                logAndSendEvent(State.EATING.name(), eatingClock);
                Thread.sleep(random.nextInt(1500, 3000));

                // 4. DONE -> fulfill any deferred neighbor requests; keep unrequested forks locally as DIRTY
                List<TokenTransfer> pendingTransfers = new ArrayList<>(2);
                long doneClock;
                lock.lock();
                try {
                    currentState = State.DONE;
                    doneClock = logicalClock.incrementAndGet();

                    TokenTransfer leftTransfer = prepareTransferIfPendingLocked(leftFork);
                    if (leftTransfer != null) {
                        pendingTransfers.add(leftTransfer);
                    }
                    TokenTransfer rightTransfer = prepareTransferIfPendingLocked(rightFork);
                    if (rightTransfer != null) {
                        pendingTransfers.add(rightTransfer);
                    }
                } finally {
                    lock.unlock();
                }

                logAndSendEvent(State.DONE.name(), doneClock);

                for (TokenTransfer transfer : pendingTransfers) {
                    executeTokenTransfer(transfer, false);
                }

                // Brief rest before next THINKING phase
                Thread.sleep(random.nextInt(500, 1200));

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                System.err.println("[" + philosopherId + "] Error in loop: " + e.getMessage());
                try {
                    Thread.sleep(1000);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                    break;
                }
            }
        }
    }

    private void requestForkFromNeighbor(int forkId, long timestamp) {
        int neighborIndex = neighborIndexForFork(forkId);
        if (neighborIndex < 0) {
            return;
        }
        String targetPeerId = "P" + neighborIndex;
        Integer port = PEER_PORTS.get(targetPeerId);
        if (port == null || targetPeerId.equals(philosopherId)) {
            return;
        }
        philosopherClient.sendRequest(targetPeerId, port, philosopherId, philosopherIndex, timestamp, forkId);
    }

    /**
     * Handles an incoming HTTP fork request from a fork-sharing neighbor.
     */
    public void handleRequest(String requesterId, int requesterIndex, long timestamp, int forkId) {
        int expectedNeighbor = neighborIndexForFork(forkId);
        if (expectedNeighbor < 0 || requesterIndex != expectedNeighbor) {
            return;
        }

        TokenTransfer immediateTransfer = null;
        boolean reRequestAfterYield = false;

        lock.lock();
        try {
            logicalClock.updateAndGet(current -> Math.max(current, timestamp) + 1);

            // Ignore duplicate retries of the request we already fulfilled
            if (timestamp > 0 && timestamp == lastServedRequestTs[forkId]) {
                return;
            }

            pendingRequest[forkId] = true;
            pendingRequestTs[forkId] = timestamp;

            if (hasFork[forkId] && !tokenInFlight[forkId]) {
                if (currentState == State.THINKING || currentState == State.DONE) {
                    immediateTransfer = prepareTransferLocked(forkId);
                } else if (currentState == State.HUNGRY && dirty[forkId]) {
                    // Chandy-Misra: yield DIRTY fork when HUNGRY, never yield a CLEAN fork
                    immediateTransfer = prepareTransferLocked(forkId);
                    reRequestAfterYield = true;
                }
                // If EATING, or HUNGRY holding a CLEAN fork: defer transfer until DONE
            }
        } finally {
            lock.unlock();
        }

        if (immediateTransfer != null) {
            executeTokenTransfer(immediateTransfer, reRequestAfterYield);
        }
    }

    /**
     * Handles an incoming HTTP fork token transfer from a fork-sharing neighbor.
     */
    public void handleToken(int forkId, String senderId, long timestamp) {
        if (neighborIndexForFork(forkId) < 0) {
            return;
        }

        lock.lock();
        try {
            if (timestamp > 0) {
                logicalClock.updateAndGet(current -> Math.max(current, timestamp) + 1);
            } else {
                logicalClock.incrementAndGet();
            }

            hasFork[forkId] = true;
            // Freshly received fork is CLEAN while HUNGRY (cannot be stolen before we eat);
            // if received while THINKING/DONE, keep it DIRTY so a neighbor can immediately claim it.
            dirty[forkId] = (currentState != State.HUNGRY);

            System.out.println("[" + philosopherId + "] RECEIVED token F" + forkId
                    + " from " + senderId + (dirty[forkId] ? " (DIRTY)" : " (CLEAN)"));
            tokensChanged.signalAll();
        } finally {
            lock.unlock();
        }
    }

    private TokenTransfer prepareTransferIfPendingLocked(int forkId) {
        if (hasFork[forkId] && !tokenInFlight[forkId] && pendingRequest[forkId]) {
            return prepareTransferLocked(forkId);
        }
        return null;
    }

    private TokenTransfer prepareTransferLocked(int forkId) {
        int neighborIndex = neighborIndexForFork(forkId);
        String targetPeerId = "P" + neighborIndex;
        Integer targetPort = PEER_PORTS.get(targetPeerId);
        if (targetPort == null) {
            return null;
        }

        long servedTs = pendingRequestTs[forkId];
        long sendClock = logicalClock.incrementAndGet();

        hasFork[forkId] = false;
        dirty[forkId] = false;
        pendingRequest[forkId] = false;
        tokenInFlight[forkId] = true;

        return new TokenTransfer(forkId, targetPeerId, targetPort, servedTs, sendClock);
    }

    private void executeTokenTransfer(TokenTransfer transfer, boolean reRequestIfHungry) {
        boolean delivered = philosopherClient.sendToken(
                transfer.targetPeerId,
                transfer.targetPort,
                transfer.forkId,
                philosopherId,
                transfer.sendClock
        );

        boolean shouldReRequest = false;
        long reRequestTs = 0;

        lock.lock();
        try {
            tokenInFlight[transfer.forkId] = false;
            if (delivered) {
                if (transfer.servedRequestTs > 0) {
                    lastServedRequestTs[transfer.forkId] = transfer.servedRequestTs;
                    if (pendingRequest[transfer.forkId] && pendingRequestTs[transfer.forkId] == transfer.servedRequestTs) {
                        pendingRequest[transfer.forkId] = false;
                    }
                }
                if (reRequestIfHungry && currentState == State.HUNGRY && !hasFork[transfer.forkId]) {
                    shouldReRequest = true;
                    reRequestTs = myRequestTimestamp;
                }
            } else {
                // Token conservation: neighbor unreachable/timed out -> recover token locally as DIRTY
                if (!hasFork[transfer.forkId]) {
                    hasFork[transfer.forkId] = true;
                    dirty[transfer.forkId] = true;
                }
            }
            tokensChanged.signalAll();
        } finally {
            lock.unlock();
        }

        if (delivered) {
            System.out.println("[" + philosopherId + "] SENT token F" + transfer.forkId
                    + " to " + transfer.targetPeerId);
            if (shouldReRequest) {
                requestForkFromNeighbor(transfer.forkId, reRequestTs);
            }
        }
    }

    private int neighborIndexForFork(int forkId) {
        if (forkId == leftFork) {
            return leftNeighborIndex;
        }
        if (forkId == rightFork) {
            return rightNeighborIndex;
        }
        return -1;
    }

    private void transitionAndPublish(State newState) {
        long clock;
        lock.lock();
        try {
            currentState = newState;
            clock = logicalClock.incrementAndGet();
        } finally {
            lock.unlock();
        }
        logAndSendEvent(newState.name(), clock);
    }

    private void logAndSendEvent(String state, long clock) {
        System.out.println("[" + philosopherId + "] State -> " + state + " (clock=" + clock + ")");
        PhilosopherEvent event = new PhilosopherEvent(philosopherId, state, clock);
        try {
            if (kafkaTemplate != null) {
                kafkaTemplate.send("philosopher-events", philosopherId, event);
            }
        } catch (Exception e) {
            // Kafka unavailable: keep distributed protocol running
        }
    }

    private String describeOwnedForks() {
        List<String> owned = new ArrayList<>();
        lock.lock();
        try {
            if (hasFork[leftFork]) {
                owned.add("F" + leftFork + (dirty[leftFork] ? "(D)" : "(C)"));
            }
            if (hasFork[rightFork]) {
                owned.add("F" + rightFork + (dirty[rightFork] ? "(D)" : "(C)"));
            }
        } finally {
            lock.unlock();
        }
        return owned.toString();
    }

    public Map<String, Object> getStatusSnapshot() {
        Map<String, Object> snapshot = new LinkedHashMap<>();
        lock.lock();
        try {
            snapshot.put("philosopherId", philosopherId);
            snapshot.put("index", philosopherIndex);
            snapshot.put("state", currentState.name());
            snapshot.put("logicalClock", logicalClock.get());
            snapshot.put("eatCount", eatCount.get());
            snapshot.put("leftFork", leftFork);
            snapshot.put("rightFork", rightFork);
            snapshot.put("hasLeftFork", hasFork[leftFork]);
            snapshot.put("leftDirty", dirty[leftFork]);
            snapshot.put("hasRightFork", hasFork[rightFork]);
            snapshot.put("rightDirty", dirty[rightFork]);
        } finally {
            lock.unlock();
        }
        return snapshot;
    }

    private static class TokenTransfer {
        final int forkId;
        final String targetPeerId;
        final int targetPort;
        final long servedRequestTs;
        final long sendClock;

        TokenTransfer(int forkId, String targetPeerId, int targetPort, long servedRequestTs, long sendClock) {
            this.forkId = forkId;
            this.targetPeerId = targetPeerId;
            this.targetPort = targetPort;
            this.servedRequestTs = servedRequestTs;
            this.sendClock = sendClock;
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
