package com.example.eventreliability;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.IntStream;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.core.ConsumerFactory;

public class OutboxTopicReader implements AutoCloseable {

  private static final int PARTITIONS = 3;

  private final Consumer<String, String> consumer;
  private final List<TopicPartition> topicPartitions;

  OutboxTopicReader(ConsumerFactory<String, String> consumerFactory, String topic) {
    this.consumer = consumerFactory.createConsumer("outbox-topic-reader", null);
    this.topicPartitions = IntStream.range(0, PARTITIONS)
        .mapToObj(partition -> new TopicPartition(topic, partition))
        .toList();
    this.consumer.assign(topicPartitions);
  }

  public void skipExistingRecords() {
    consumer.seekToEnd(topicPartitions);
    topicPartitions.forEach(consumer::position);
  }

  public List<ConsumerRecord<String, String>> readNewRecords() {
    var endOffsets = consumer.endOffsets(topicPartitions);
    var records = new ArrayList<ConsumerRecord<String, String>>();
    while (topicPartitions.stream().anyMatch(partition -> consumer.position(partition) < endOffsets.get(partition))) {
      consumer.poll(Duration.ofMillis(200)).forEach(records::add);
    }
    return records;
  }

  @Override
  public void close() {
    consumer.close();
  }

}
