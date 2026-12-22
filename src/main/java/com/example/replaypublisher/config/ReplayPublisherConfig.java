package com.example.replaypublisher.config;

import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.support.ProducerListener;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@EnableConfigurationProperties(ReplayPublisherOutboxProperties.class)
public class ReplayPublisherConfig {

  @Bean
  ProducerListener<Object, Object> silentProducerListener() {
    return new ProducerListener<>() {
    };
  }

}
