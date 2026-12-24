package ru.example.cdr;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableAsync;
import org.springframework.scheduling.annotation.EnableScheduling;

/** Запускает Spring Boot-приложение обработки и тарификации звонков. */
@SpringBootApplication
@ConfigurationPropertiesScan
@EnableScheduling
@EnableAsync
public class CdrProcessorApplication {

    /** Запускает приложение с переданными аргументами. */
    public static void main(String[] args) {
        SpringApplication.run(CdrProcessorApplication.class, args);
    }
}
