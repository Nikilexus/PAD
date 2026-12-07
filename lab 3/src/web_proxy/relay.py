"""Publish committed employee events to the Lab 1–2 TCP broker."""

import sqlite3
import time

from src.integration_service.protocol import ProtocolError

from .http import log_event


def publish_next(store, sender):
    queued = store.next_event()
    if queued is None:
        return False
    sequence, message = queued
    fields = {"component": "relay", "correlationId": message.correlation_id, "messageId": message.id,
              "type": message.type}
    try:
        sender.publish(message)
        store.confirm_event(sequence)
    except (OSError, ProtocolError, sqlite3.Error) as error:
        log_event("broker.publish_failed", **fields, error=type(error).__name__)
        return False
    log_event("broker.published", **fields)
    return True


def relay_events(store, sender):
    while True:
        try:
            if publish_next(store, sender):
                continue
        except sqlite3.Error as error:
            log_event("relay.storage_error", component="relay", error=type(error).__name__)
        time.sleep(1)
