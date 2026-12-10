# TX02 stream publication ordering

The SQL mapping gives each EventId one publishing ID. A single active producer must publish IDs in ascending order for its stream. The relay must stop on the first unknown confirmation and retry that EventId before advancing. A lease alone cannot fence a producer that still has broker access. Broker connection fencing, retention checks, and crash tests are required before enabling the relay.

The current OutboxPump reads by creation time and does not enforce allocation order, so it remains disconnected from RabbitMQ Streams. A later increment must read persisted mappings in producer/ID order and coordinate allocation with the same serialized publisher.

Development race probe: two independent StreamSystem instances used the same producer reference. Producer B sent publishing ID 2 first; producer A then sent ID 1. Both callbacks reported Confirmed, yet the broker message count increased by only one after metrics settled and the last publishing ID was 2. Thus broker confirmation of a stale/lower ID does not prove its payload was appended. No operational relay may use this producer arrangement. A single fenced owner and ascending SQL allocation/send order are required before enabling TX02.

The stream-management plugin was enabled to target a TCP connection for a forced close. The management API returned no stream connections during the attempted harness run, and the callback arrived before a target connection could be closed. This attempt does not establish an in-flight network-cut result. The application-side lost-confirmation and broker-restart replay tests remain separate evidence.
