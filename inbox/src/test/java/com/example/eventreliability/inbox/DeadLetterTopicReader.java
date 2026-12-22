package com.example.eventreliability.inbox;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.springframework.kafka.core.ConsumerFactory;

public class DeadLetterTopicReader implements AutoCloseable {

  private final Consumer<byte[], byte[]> consumer;
  private final List<TopicPartition> topicPartitions;

  DeadLetterTopicReader(ConsumerFactory<byte[], byte[]> consumerFactory, String topic) {
    this.consumer = consumerFactory.createConsumer("dead-letter-topic-reader", null);
    this.topicPartitions = List.of(new TopicPartition(topic, 0));
    this.consumer.assign(topicPartitions);
  }

  public void skipExistingRecords() {
    consumer.seekToEnd(topicPartitions);
    topicPartitions.forEach(consumer::position);
  }

  public List<ConsumerRecord<byte[], byte[]>> readNewRecords() {
    var endOffsets = consumer.endOffsets(topicPartitions);
    var records = new ArrayList<ConsumerRecord<byte[], byte[]>>();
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
