# Adde

An audit log that shows if someone has changed it.

Systems send events ("test_user created ticket ZX-1011") over Kafka or REST. Adde checks each event against a schema, stores it in Postgres and links it to the one before with a checksum. If anyone edits, removes or reorders an event afterwards, even directly in the database, verification points to where.

```mermaid
flowchart LR
  S[Your systems] -->|REST| A[Adde]
  S --> K[(Kafka)] --> A
  A -->|event + checksum| P[(Postgres)]
  A -->|cannot be stored| D[(Dead letter topic)]
```

## Try it

You need Go, Docker, `curl` and [just](https://github.com/casey/just).

```bash
just up      # Postgres and Kafka
just run     # Adde, with keys meant only for local use
```

In another terminal, describe your events and send one over Kafka:

```bash
curl -X POST localhost:8080/api/data-model/audit_log -H "X-API-Key: dev-admin-key" -d '{
  "columns": [
    {"user_name": "text"},
    {"action": "text"},
    {"ticket_id": "text", "nullable": true},
    {"happened_at": "timestamptz"}
  ]}'

echo '{"table": "audit_log", "schema_version": 1, "data": {"user_name": "test_user", "action": "created ticket", "ticket_id": "ZX-1011", "happened_at": "2026-12-29T10:00:00Z"}}' | just send

just verify
# {"ok":true,"events":1,"head":{"seq":1,"hash":"673b..."}}
```

Now change history behind Adde's back:

```bash
docker compose exec postgres psql -U adde -c \
  "UPDATE _ledger SET data = replace(data, 'test_user', 'someone_else')"

just verify
# {"ok":false, ... "problem":"event was changed, or was written with another key","problem_seq":1}
```

`just reset` deletes everything.

## How the checksums work

```
checksum 1 = HMAC(key, event 1 + zeros)
checksum 2 = HMAC(key, event 2 + checksum 1)
checksum 3 = HMAC(key, event 3 + checksum 2)
```

- **Each checksum includes the previous one.** Changing event 1 breaks the chain from there on.
- **They need a key.** With plain hashes, someone who can write to the database could change an event and recalculate the rest. With an HMAC they also need `ADDE_CHAIN_KEY`, which is never stored in the database.
- **The query tables are checked too.** Events are kept as received in `_ledger`. Tables such as `audit_log` are copies for querying, and verification compares them with the ledger.

### Save checkpoints somewhere else

Someone can still restore an old backup, or cut off the end of the log and reset the stored end. The shorter chain is valid. To reveal that, regularly save the end of the chain in a place the database administrators cannot change:

```bash
curl localhost:8080/api/chain/head -H "X-API-Key: ..."
# {"seq":1042,"hash":"9f2c..."}
```

Later, check that it is still there:

```bash
curl "localhost:8080/api/chain/verify?seq=1042&hash=9f2c..." -H "X-API-Key: <admin key>"
```

## Kafka

- **Nothing is lost if Adde stops.** An offset is committed only after the event is in Postgres or in the dead letter topic.
- **Nothing is stored twice.** Kafka can deliver a message again. Adde remembers each message's position and skips it.
- **Bad events do not block the rest.** An event that can never be stored goes to `adde-events.dlq`, with the reason in the `adde-error` header. See them with `just rejected`.
- **If Postgres is down, Adde waits** and tries again, in order.

Set the `adde-system` header to say which system sent the event. Adde cannot check it, so use Kafka's access control to decide who may write to the topic.

## API

Send a key in `X-API-Key`. Create one for each system with `just mint my-service`.

| Request | Does |
|---|---|
| `POST /api/events/{table}` | Store an event. Returns its number and checksum |
| `POST /api/data-model/{table}` | Create a table, or a new version of it |
| `GET /api/data-model`, `GET /api/data-model/{table}` | Read schemas |
| `DELETE /api/data-model/{table}` | Delete a table that has no events |
| `GET /api/chain/head` | The end of the chain |
| `GET /api/chain/verify` | Check the whole log (admin) |
| `PUT /api/keys/mint`, `GET /api/keys`, `DELETE /api/keys/{system}` | Manage keys (admin) |

Column types: `text`, `uuid`, `smallint`, `int`, `bigint`, `numeric`, `double precision`, `boolean`, `date`, `timestamptz`, `jsonb`, `inet`.

Settings are in `config.yaml`. `ADDE_AUTH_ADMIN_KEY` and `ADDE_CHAIN_KEY` are required.

## Known limitations

- **The checksums reveal changes, they do not prevent them.** Someone with both the database and the chain key can rewrite the log. Only a checkpoint saved elsewhere reveals that.
- **Events are written one at a time**, because each needs the checksum before it. That limits throughput.
- **Verification reads the whole log**, so it gets slower as the log grows.
- **The chain key cannot be changed** without breaking verification of older events.
- **Old events are never deleted.** Audit logs often contain personal data, so plan for this before real use.
- **Schema definitions are not in the chain**, and any API key can add a schema version.
- **There is no page or API for reading events.** Query Postgres.

## Tests

```bash
just up
just test
```

## License

[Apache 2.0](LICENSE)
