# TX02 stream publication ordering

The SQL mapping gives each EventId one publishing ID. A single active producer must publish IDs in ascending order for its stream. The relay must stop on the first unknown confirmation and retry that EventId before advancing. A lease alone cannot fence a producer that still has broker access. Broker connection fencing, retention checks, and crash tests are required before enabling the relay.

The current OutboxPump reads by creation time and does not enforce allocation order, so it remains disconnected from RabbitMQ Streams. A later increment must read persisted mappings in producer/ID order and coordinate allocation with the same serialized publisher.
