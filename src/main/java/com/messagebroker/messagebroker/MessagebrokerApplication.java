package com.messagebroker.messagebroker;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableKafka
@EnableScheduling
public class MessagebrokerApplication {

	public static void main(String[] args) {
		SpringApplication.run(MessagebrokerApplication.class, args);
	}

}
