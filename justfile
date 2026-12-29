# Adde: commands for local development

export ADDE_AUTH_ADMIN_KEY := env("ADDE_AUTH_ADMIN_KEY", "dev-admin-key")
export ADDE_CHAIN_KEY := env("ADDE_CHAIN_KEY", "dev-chain-key-only-for-local-use")

topics := "docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --if-not-exists --topic"

# Start Postgres and Kafka
up:
    docker compose up -d --wait
    {{topics}} adde-events
    {{topics}} adde-events.dlq

# Stop them, keeping the events
down:
    docker compose down

# Stop them and delete all events
reset:
    docker compose down -v

# Run Adde
run:
    go run ./cmd/adde

build:
    go build -o bin/adde ./cmd/adde

# Run all tests. The ones that need a database use a temporary schema in it.
test:
    ADDE_TEST_DSN=postgres://adde:adde@localhost:54329/adde go test ./...

# Create an API key: just mint my-service
mint name:
    @curl -s -X PUT localhost:8080/api/keys/mint -H "X-API-Key: $ADDE_AUTH_ADMIN_KEY" -d '{"system-name": "{{name}}"}'

# Send one line of JSON from stdin to Kafka
send:
    docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic adde-events

# Show the events that were rejected, and why
rejected:
    docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic adde-events.dlq --from-beginning --timeout-ms 5000 --property print.headers=true

# Check the whole log
verify:
    @curl -s localhost:8080/api/chain/verify -H "X-API-Key: $ADDE_AUTH_ADMIN_KEY"
