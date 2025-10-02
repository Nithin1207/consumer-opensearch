package com.nithin.producer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.stereotype.Component;

import java.util.Properties;

@Configuration
public class KafkaProducerConfig {

    @Bean // Add @Bean - Spring creates ONE instance
    public KafkaProducer<String, String> kafkaProducer() {
        Properties properties = new Properties();
        properties.setProperty("bootstrap.servers", "localhost:9092");
        properties.setProperty("key.serializer", StringSerializer.class.getName());
        properties.setProperty("value.serializer", StringSerializer.class.getName());
        properties.setProperty("acks", "all");
        properties.setProperty("retries", "3");
        properties.setProperty("retry.backoff.ms", "100");
        properties.setProperty("request.timeout.ms", "15000");
        properties.setProperty("batch.size", "16384");
        properties.setProperty("linger.ms", "1");
        properties.setProperty("buffer.memory", "33554432");

        return new KafkaProducer<>(properties);
    }
}

// Spring internally does something like:

// KafkaProducerConfig config = new KafkaProducerConfig();
// KafkaProducer<String, String> producer = config.kafkaProducer(); // Calls
// your method!

// Now Spring has a fully configured KafkaProducer object
// It stores this in its "Application Context" (a big container of objects)