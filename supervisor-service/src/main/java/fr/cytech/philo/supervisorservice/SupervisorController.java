package fr.cytech.philo.supervisorservice;

import org.springframework.web.bind.annotation.*;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

@RestController
@RequestMapping("/api/supervisor")
public class SupervisorController {

    // Fork management: ID -> isAvailable
    private final Map<Integer, Boolean> forks = new ConcurrentHashMap<>();
    private final List<String> serviceOrder = new CopyOnWriteArrayList<>();
    private final Set<String> finishedPhilosophers = Collections.synchronizedSet(new HashSet<>());

    public SupervisorController() {
        // Initialize 5 forks for the classic problem
        for (int i = 0; i < 5; i++) {
            forks.put(i, true);
        }
    }

    @PostMapping("/request/{forkId}")
    public synchronized boolean requestFork(@PathVariable int forkId, @RequestParam String philosopherId) {
        if (forks.getOrDefault(forkId, false)) {
            forks.put(forkId, false);
            System.out.println("Fork " + forkId + " granted to " + philosopherId);
            return true;
        }
        return false;
    }

    @PostMapping("/request/pair")
    public synchronized boolean requestPairForks(@RequestParam int leftFork, @RequestParam int rightFork, @RequestParam String philosopherId) {
        if (forks.getOrDefault(leftFork, false) && forks.getOrDefault(rightFork, false)) {
            forks.put(leftFork, false);
            forks.put(rightFork, false);
            System.out.println("Forks " + leftFork + " and " + rightFork + " granted to " + philosopherId);
            return true;
        }
        return false;
    }

    @PostMapping("/release/{forkId}")
    public synchronized void releaseFork(@PathVariable int forkId, @RequestParam String philosopherId) {
        forks.put(forkId, true);
        System.out.println("Fork " + forkId + " released by " + philosopherId);
    }

    @PostMapping("/done")
    public synchronized void philosopherDone(@RequestParam String philosopherId) {
        if (!serviceOrder.contains(philosopherId)) {
            serviceOrder.add(philosopherId);
        }
        finishedPhilosophers.add(philosopherId);
        System.out.println("Philosopher " + philosopherId + " is done. Current order: " + serviceOrder);
    }

    @GetMapping("/order")
    public synchronized List<String> getServiceOrder() {
        return new ArrayList<>(serviceOrder);
    }
}
