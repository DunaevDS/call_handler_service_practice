package ru.example.cdr.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

import java.util.concurrent.RejectedExecutionException;

/** Настраивает пул потоков для асинхронной записи данных биллинга. */
@Configuration(proxyBeanMethods = false)
public class ReplicationConfig {

    /** Создаёт пул потоков для асинхронной репликации биллинговых данных. */
    @Bean("replicationExecutor")
    ThreadPoolTaskExecutor replicationExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setCorePoolSize(2);
        executor.setMaxPoolSize(4);
        executor.setQueueCapacity(256);
        executor.setThreadNamePrefix("cdr-replication-");
        executor.setRejectedExecutionHandler((task, pool) -> {
            if (pool.isShutdown()) {
                throw new RejectedExecutionException("Executor replication остановлен");
            }
            // Выполнение задачи в вызывающем потоке при переполнении.
            task.run();
        });
        executor.setWaitForTasksToCompleteOnShutdown(true);
        executor.setAwaitTerminationSeconds(30);
        return executor;
    }
}
