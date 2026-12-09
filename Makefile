.PHONY: help test test-integration generate migrate run lint

help:
	@echo "Available commands:"
	@echo "  make generate  Generate API code from OpenAPI"
	@echo "  make migrate   Apply database migrations"
	@echo "  make run       Run the Trip Service"
	@echo "  make test      Run tests with race detector"
	@echo "  make test-integration  Run PostgreSQL integration tests"
	@echo "  make lint      Run golangci-lint"

test:
	go test -race -cover ./...

test-integration:
	set -a; . ./.env; set +a; go test -race -tags=integration ./internal/repository/... ./internal/consumer/... ./cmd/trip-service

generate:
	go tool oapi-codegen -config api/oapi-codegen.yaml contracts/openapi/trip-service.openapi.yaml
	go tool oapi-codegen -generate types -package pushapi -o internal/generated/push/api.gen.go contracts/openapi/push-service.openapi.yaml
	protoc -I contracts/proto --plugin=protoc-gen-go="$$(go tool -n protoc-gen-go)" --plugin=protoc-gen-go-grpc="$$(go tool -n protoc-gen-go-grpc)" --go_out=internal/generated --go_opt=paths=source_relative --go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative contracts/proto/trip/v1/trip_service.proto
	protoc -I contracts/proto --plugin=protoc-gen-go="$$(go tool -n protoc-gen-go)" --plugin=protoc-gen-go-grpc="$$(go tool -n protoc-gen-go-grpc)" --go_out=internal/generated --go_opt=paths=source_relative '--go_opt=Mpush/v1/push.proto=github.com/Smoz1e/Bulatov_Ilya_Lab/internal/generated/push/v1;pushv1' --go-grpc_out=internal/generated --go-grpc_opt=paths=source_relative '--go-grpc_opt=Mpush/v1/push.proto=github.com/Smoz1e/Bulatov_Ilya_Lab/internal/generated/push/v1;pushv1' contracts/proto/push/v1/push.proto
	go generate ./internal/...

lint:
	golangci-lint run ./...

migrate:
	set -a; . ./.env; set +a; go tool goose -dir migrations postgres "$$DATABASE_URL" up

run:
	set -a; . ./.env; set +a; go run ./cmd/trip-service
