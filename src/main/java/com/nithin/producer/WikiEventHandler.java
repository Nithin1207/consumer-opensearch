package com.nithin.producer;

import com.launchdarkly.eventsource.EventHandler;
import com.launchdarkly.eventsource.MessageEvent;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

@Component
public class WikiEventHandler implements EventHandler {
    private static final Logger logger = LoggerFactory.getLogger(WikiEventHandler.class);

    @Autowired
    private KafkaProducer<String, String> kafkaProducer;

    @Override
    public void onOpen() {
        logger.info("Connection opened");
    }

    @Override
    public void onMessage(String event, MessageEvent message) {
        logger.info("Event data: {}", message.getData());
        System.out.println(message.getData());
        ProducerRecord<String, String> producerRecord = new ProducerRecord<>("postData", message.getData());
        kafkaProducer.send(producerRecord);

    }

    @Override
    public void onError(Throwable t) {
        logger.error("Error in EventHandler", t);
    }

    @Override
    public void onClosed() {
        logger.info("Connection closed");
    }

    @Override
    public void onComment(String comment) {
        logger.debug("SSE comment: {}", comment);
    }
}