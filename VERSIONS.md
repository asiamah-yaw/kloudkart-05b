# Versions

Author: Yaw Omari Asiamah. Date: 2026-12-18.

## Course bundle

Downloaded from Evalu8 as `resources Module 05.zip` (folder `resources Module 5B`) and copied into this repository unchanged. `.gitattributes` marks these files `-text`, so Git never changes their bytes.

| File | SHA-256 |
|---|---|
| `event_generator.py` | `9D5D0E80E783F73943BA52FD84D94849B6E5E9CE93E33EB4470AD2F1A9C9376D` |
| `docker-compose.yml` | `3F38115BA24943509A663EC21FDFF6F62A83FD0B67093A3D722733CD06AA5120` |
| `.env.example` | `DD3A6821CE61DE6849C691E00BF95B11440E345EF822FA98D3EDB948498BEC93` |
| `spark/Dockerfile` | `C0AFC829B7E210F94AF0C40045B2FE7D5BF801A5C5B8EBF1800CB83A255FF28B` |

To check a file: `sha256sum <file>` (Linux, macOS, Git Bash) or `Get-FileHash -Algorithm SHA256 <file>` (PowerShell).

## Runtime versions

Recorded from real output by `python tools/env_check.py` on 2026-12-18 (report: `reports/env_check.txt`).

| Component | Version |
|---|---|
| Spark (container `kloudkart-spark:4.1.3`) | 4.1.3 |
| Java (container) | OpenJDK 17.0.19 |
| Python (container, runs the jobs) | 3.10.12 |
| psycopg (container) | 3.3.6 |
| PostgreSQL JDBC driver (container) | 42.7.13 |
| PostgreSQL (container `postgres:16`) | 16.16 |
| Docker Engine / Docker Compose | 29.10.1 / 5.8.1 |
| Python (host, runs the generator and `tools/`) | 3.15.2 |

Spark container limits: 2 CPUs and 4 GiB (`reports/env_check.txt`).
