🚀 Telemetry Pipeline
A event-driven telemetry and log monitoring system built with Go and RabbitMQ, containerized via Docker Compose.

📌 Project Focus: An educational study on distributed messaging systems, asynchronous event streaming, in-memory stream processing, and resilient notification policies.

Architecture & Microservices
The project is split into three decoupled microservices following clean architecture principles:

Generator (Producer): Simulates and streams system log events.

Analyzer (Consumer/Engine): Processes streams in real-time, performing in-memory time-window aggregation to detect error spikes (HTTP 500) without heavy databases.

Notifier (Policy): Enforces anti-flood silencing rules and dispatches instant webhooks to external integrations.