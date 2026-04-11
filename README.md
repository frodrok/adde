<<<<<<< HEAD
# Adde

A configurable, schema-flexible audit logging service written in Go.

**License:** Business Source License 1.1 — source available, commercial use prohibited for 4 years from release. Converts to Apache 2.0 thereafter.

---

## Quick start

```bash
just up       # start Postgres, FalkorDB, Kafka
just run      # start Adde (uses dev-admin-key)
```

## Mint an API key

```bash
just mint my-service
# → { "api-key": "alk_...", "system-name": "my-service" }
```

## Create a schema

```bash
curl -X POST http://localhost:8080/api/data-model/audit_log \
  -H "X-API-Key: alk_..." \
  -H "Content-Type: application/json" \
  -d '{
    "columns": [
      {"user_name": "text",  "nullable": false, "graph_role": "user",   "graph_identity": true},
      {"action":    "text",  "nullable": false},
      {"ticket_id": "text",  "nullable": true,  "graph_role": "entity", "graph_identity": true, "entity_type": "ticket"},
      {"timestamp": "timestamptz", "nullable": false}
    ]
  }'
```

## Send an event

```bash
curl -X POST http://localhost:8080/api/events/audit_log \
  -H "X-API-Key: alk_..." \
  -H "Content-Type: application/json" \
  -d '{
    "table": "audit_log",
    "schema_version": 1,
    "data": {
      "user_name": "fredrikh",
      "action": "created ticket",
      "ticket_id": "ZX-1011",
      "timestamp": "2025-04-11T10:00:00Z"
    }
  }'
```

## Configuration

See `config.yaml`. All values can be overridden via environment variables prefixed `ADDE_`, e.g. `ADDE_AUTH_ADMIN_KEY`.
=======
# adde
>>>>>>> d1ea7e60cea675bb3644cca73a72be2df47b2099
