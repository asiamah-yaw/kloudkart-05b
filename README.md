# Kloud Kart Lab 5B: live shopper activity

Author: Yaw Omari Asiamah
Date: 2026-12-18

A Spark Structured Streaming job that reads the web team's shopper-event feed and writes it to PostgreSQL, with a live per-category scoreboard.

## Status

Repository set up with the course bundle (checksums in `VERSIONS.md`). Nothing has been built or run yet.

## Files from the course

| File | What it is |
|---|---|
| `event_generator.py` | The shopper-event feed simulator |
| `docker-compose.yml` | PostgreSQL 16 and the Spark 4.1.3 container |
| `spark/Dockerfile` | The Spark image, with the PostgreSQL JDBC driver, the Kafka connector and psycopg |
| `.env.example` | Template for `.env`, which holds the database password and is never committed |
