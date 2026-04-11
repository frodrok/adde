# Adde — local dev commands

# Start all infrastructure (Postgres, FalkorDB, Kafka)
up:
    docker compose up -d
    @echo "Waiting for services..."
    @docker compose wait postgres kafka || true
    @echo "Infrastructure ready."

# Stop all infrastructure
down:
    docker compose down

# Stop and remove volumes (clean slate)
reset:
    docker compose down -v

# Run the service (requires config.yaml with admin key set)
run:
    ADDE_AUTH_ADMIN_KEY=dev-admin-key go run ./cmd/adde

# Run with a custom config
run-config cfg:
    ADDE_CONFIG={{cfg}} go run ./cmd/adde

# Build binary
build:
    go build -o bin/adde ./cmd/adde

# Run tests
test:
    go test ./...

# Tidy dependencies
tidy:
    go mod tidy

# Lint (requires golangci-lint)
lint:
    golangci-lint run ./...

# Mint an API key (requires running service)
# Usage: just mint my-service
mint name:
    curl -s -X PUT http://localhost:8080/api/keys/mint \
        -H "X-API-Key: dev-admin-key" \
        -H "Content-Type: application/json" \
        -d '{"system-name": "{{name}}"}' | jq

# List API keys
keys:
    curl -s http://localhost:8080/api/keys \
        -H "X-API-Key: dev-admin-key" | jq

# List schemas
schemas:
    curl -s http://localhost:8080/api/data-model \
        -H "X-API-Key: dev-admin-key" | jq
