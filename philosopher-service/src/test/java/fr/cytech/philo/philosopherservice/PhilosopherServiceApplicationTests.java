package fr.cytech.philo.philosopherservice;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;

@SpringBootTest(properties = "philosopher.autostart=false")
class PhilosopherServiceApplicationTests {

    @Test
    void contextLoads() {
    }

}
