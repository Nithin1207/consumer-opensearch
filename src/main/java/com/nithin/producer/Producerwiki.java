package com.nithin.producer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import com.launchdarkly.eventsource.EventHandler;
import com.launchdarkly.eventsource.EventSource;
import java.net.URI;
import java.time.Duration;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import okhttp3.Headers;

@Component
public class Producerwiki {

    private String dataProducer = "https://stream.wikimedia.org/v2/stream/recentchange";
    URI uri = URI.create(dataProducer);

    @Autowired
    WikiEventHandler eventHandler;

    @Autowired
    private KafkaProducer<String, String> kafkaProducer;

    // new KafkaProducer<>(properties);
    // producerConfig.config()

    public void producer() {

        // ----------------------------------------------------------------------------------------------------

        Headers headers = new Headers.Builder()
                .add("User-Agent", "nithinProducer/1.1 (https://nithin.com/conatct)")
                .add("Accept", "text/event-stream")
                .add("Cache-Control", "no-cache")
                .build();

        EventSource eventSource = new EventSource.Builder(eventHandler, uri)
                .headers(headers)
                .reconnectTime(Duration.ofSeconds(3))
                .readTimeout(Duration.ofSeconds(60))
                .build();

        eventSource.start();

        // -----------------------------------------------------------------------------------------------------

        try {
            System.out.println("EventSource started. Will run for 5 minutes...");
            TimeUnit.MINUTES.sleep(1);
        } catch (InterruptedException e) {
            System.err.println("Application interrupted: " + e.getMessage());
            Thread.currentThread().interrupt();
        } finally {
            System.out.println("Shutting down EventSource...");
            eventSource.close();
            kafkaProducer.close();
            System.out.println("EventSource and Kafka producer stopped after 5 minutes.");
        }

    }

}
