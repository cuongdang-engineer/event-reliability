package com.example.eventreliability.inbox.service;

public class UnusableRecordException extends RuntimeException {

  public UnusableRecordException(String reason) {
    super(reason);
  }

}
