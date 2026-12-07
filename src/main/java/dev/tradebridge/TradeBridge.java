package dev.tradebridge;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.scheduling.annotation.EnableScheduling;
import org.springframework.util.backoff.FixedBackOff;

@EnableScheduling
@SpringBootApplication
public class TradeBridge {
    static final String TOPIC = "accepted-trades.v1";

    public static void main(String[] args) {
        SpringApplication.run(TradeBridge.class, args);
    }

    @Bean
    NewTopic acceptedTrades() {
        return TopicBuilder.name(TOPIC).partitions(6).replicas(1).build();
    }

    @Bean
    DefaultErrorHandler kafkaErrorHandler() {
        return new DefaultErrorHandler(new FixedBackOff(2_000, FixedBackOff.UNLIMITED_ATTEMPTS));
    }
}
