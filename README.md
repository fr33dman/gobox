# GoBoX

A transactional outbox for Go applications, PostgreSQL and Kafka. Prepared for work in k8s environment.

Write an event and its business change in one pgx transaction. A separate
relay publishes committed events to Kafka by polling or logical replication.
Delivery is at least once. Deduplicate by event ID.

## Why does it exist?

Mostly all outbox libraries use either polling relay or doesn't write relay at all and handing this over under your responsibility.
But even if they write reply code - they never build it and provide docker image, that I can use without building it myself.

As for me, I want to skip process of writing repeating code and build docker image myself. 
I want to add library to my service, add one pod to my deployment with open image and use it, minimum hand actions.
I want this replay process be production ready, well tested, with known performance, with metrics, graceful shutdowns and other
production-must-be things.

That's why I decided to create library that works good enough for 99% projects with minimum hand actions and maximum 
performance under the hood in auto mode with all needed telemetry.

## Documentation

- [Quick start](docs/usage/quick-start.md) · [Run the relay](docs/usage/relay.md)
- [Examples](examples/README.md) · [Kubernetes deployments](examples/README.md#kubernetes)
- [Architecture](docs/arch/architecture.md)
- [Benchmarks](docs/bench/benchmarks.md)
- [Contributing](docs/dev/contribution.md) · [Tests](docs/tests/tests.md)
