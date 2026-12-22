package com.example.eventreliability.config;

import com.example.eventreliability.common.RetryBackoffCalculator;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.ProducerListener;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@EnableConfigurationProperties(EventReliabilityOutboxProperties.class)
public class EventReliabilityConfig {

  @Bean
  RetryBackoffCalculator retryBackoffCalculator(EventReliabilityOutboxProperties outboxProperties) {
    return new RetryBackoffCalculator(outboxProperties.initialBackoff(), outboxProperties.maxBackoff());
  }

  @Bean
  ProducerListener<Object, Object> silentProducerListener() {
    return new ProducerListener<>() {
    };
  }

}
