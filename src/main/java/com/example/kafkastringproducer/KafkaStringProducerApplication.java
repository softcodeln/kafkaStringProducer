package com.example.kafkastringproducer;

import com.example.kafkastringproducer.config.KafkaProperties;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.EnableConfigurationProperties;

@SpringBootApplication
@EnableConfigurationProperties(KafkaProperties.class)
public class KafkaStringProducerApplication {

    public static void main(String[] args) {
        SpringApplication.run(KafkaStringProducerApplication.class, args);
    }

}
