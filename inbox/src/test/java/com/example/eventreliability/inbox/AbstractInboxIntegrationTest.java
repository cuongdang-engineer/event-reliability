package com.example.eventreliability.inbox;

import com.example.eventreliability.inbox.repository.InboxEventRepository;
import com.example.eventreliability.inbox.scheduler.InboxPollingScheduler;
import com.example.eventreliability.inbox.service.InboxEventHandler;

import org.junit.jupiter.api.BeforeEach;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Import;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.context.bean.override.mockito.MockitoSpyBean;

@SpringBootTest(properties = "event-reliability.inbox.store-retry-interval=200ms")
@Import(TestcontainersConfiguration.class)
@MockitoSpyBean(types = KafkaTemplate.class)
public abstract class AbstractInboxIntegrationTest {

  @Autowired
  protected JdbcClient jdbcClient;

  @Autowired
  protected KafkaTemplate<Object, Object> kafkaTemplate;

  @MockitoSpyBean
  protected InboxEventRepository inboxEventRepository;

  @MockitoBean
  protected InboxEventHandler inboxEventHandler;

  @MockitoBean
  protected InboxPollingScheduler inboxPollingScheduler;

  @BeforeEach
  void startWithEmptyInbox() {
    jdbcClient.sql("truncate table inbox_event").update();
  }

}
