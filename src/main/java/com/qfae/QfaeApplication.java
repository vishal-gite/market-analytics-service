package com.qfae;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class QfaeApplication {

	public static void main(String[] args) {
		SpringApplication.run(QfaeApplication.class, args);
	}

}
