.PHONY: generate build test lint fmt vet workflowcheck ci docs configui version

# nexgen is downloaded from its GitHub release into .build/ the first time it is needed.
NEXGEN_VERSION := 0.2.13
NEXGEN_OS := $(if $(filter Darwin,$(shell uname -s)),apple-darwin,unknown-linux-gnu)
NEXGEN_ARCH := $(if $(filter arm64 aarch64,$(shell uname -m)),aarch64,x86_64)
NEXGEN := .build/nexgen-$(NEXGEN_VERSION)

$(NEXGEN):
	mkdir -p .build
	curl --silent --show-error --fail --location https://github.com/temporalio/nexgen/releases/download/v$(NEXGEN_VERSION)/nexgen-v$(NEXGEN_VERSION)-$(NEXGEN_ARCH)-$(NEXGEN_OS).tar.gz | tar --extract --gzip --directory .build nexgen
	mv .build/nexgen $@

# Generates the typed clients in clients/ from the contract, in every language nexgen supports.
# nexgen never deletes files, so a stale one from an earlier run would stay behind.
generate: $(NEXGEN)
	rm -rf clients/go clients/python clients/typescript clients/java clients/dotnet
	$(NEXGEN) go clients/kafka.nexusrpc.yaml --output clients/go/kafkaapi
	gofmt -w clients/go/kafkaapi
	$(NEXGEN) python clients/kafka.nexusrpc.yaml --output clients/python/kafkaapi
	$(NEXGEN) typescript clients/kafka.nexusrpc.yaml --output clients/typescript/kafkaapi
	$(NEXGEN) java clients/kafka.nexusrpc.yaml --output clients/java/io/temporal/connectors/kafka --package-name io.temporal.connectors.kafka
	$(NEXGEN) dotnet clients/kafka.nexusrpc.yaml --output clients/dotnet --namespace Temporalio.Connectors.Kafka

# Regenerates docs/setup.md's tables of environment variables from setup/settings.go and
# kafka/settings.go.
docs:
	go run ./configui/gendocs --file docs/setup.md

# Serves the setup page on http://localhost:8090, for working out and testing the variables.
configui:
	go run ./configui --addr localhost:8090

build:
	go build ./...

test:
	go test -race -count=1 ./...

fmt:
	golangci-lint run --fix --timeout=5m

vet:
	go vet ./...

workflowcheck:
	go vet -vettool=$$(go env GOPATH)/bin/workflowcheck ./...

lint:
	golangci-lint run --timeout=5m

# Prints the release version from version/version.go, failing unless it is a valid one.
version:
	.github/scripts/version.sh

ci: version vet workflowcheck lint test
