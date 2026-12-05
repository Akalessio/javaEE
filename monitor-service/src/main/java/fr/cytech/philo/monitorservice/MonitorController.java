package fr.cytech.philo.monitorservice;

import org.springframework.stereotype.Controller;
import org.springframework.ui.Model;
import org.springframework.web.bind.annotation.*;

import java.util.*;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.stream.Collectors;

@Controller
public class MonitorController {

    private final Queue<PhilosopherEvent> events = new ConcurrentLinkedQueue<>();

    @PostMapping("/api/monitor/events")
    @ResponseBody
    public void addEvent(@RequestBody PhilosopherEvent event) {
        events.add(event);
    }

    @GetMapping("/api/monitor/events")
    @ResponseBody
    public List<PhilosopherEvent> getEvents() {
        return events.stream()
                .sorted(Comparator.comparing(PhilosopherEvent::getPhilosopherId)
                        .thenComparing(PhilosopherEvent::getLogicalClock))
                .collect(Collectors.toList());
    }

    @GetMapping("/dashboard")
    public String dashboard(Model model) {
        List<PhilosopherEvent> sortedEvents = getEvents();
        model.addAttribute("events", sortedEvents);
        return "dashboard";
    }
}
