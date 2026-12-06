package fr.cytech.philo.philosopherservice;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/philosopher")
public class PhilosopherController {

    @Autowired
    private PhilosopherRunner philosopherRunner;

    @PostMapping("/request")
    public void receiveRequest(@RequestParam String requesterId,
                               @RequestParam int requesterIndex,
                               @RequestParam long timestamp,
                               @RequestParam int forkId) {
        philosopherRunner.handleRequest(requesterId, requesterIndex, timestamp, forkId);
    }

    @PostMapping("/token")
    public void receiveToken(@RequestParam int forkId,
                             @RequestParam String senderId,
                             @RequestParam(defaultValue = "0") long timestamp) {
        philosopherRunner.handleToken(forkId, senderId, timestamp);
    }

    @GetMapping("/status")
    public Map<String, Object> status() {
        return philosopherRunner.getStatusSnapshot();
    }
}
