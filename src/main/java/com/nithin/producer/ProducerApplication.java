package com.nithin.producer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.ApplicationContext;

@SpringBootApplication
public class ProducerApplication {

	public static void main(String[] args) {
		ApplicationContext context = SpringApplication.run(ProducerApplication.class, args);
		Producerwiki producer = context.getBean(Producerwiki.class);
		producer.producer();

	}

}
