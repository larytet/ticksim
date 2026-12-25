.PHONY: test vet build remote-test remote-bench e2e

build:
	CGO_ENABLED=0 go build -o bin/ticksim ./cmd/ticksim

vet:
	go vet ./...

test: vet
	go test -count=1 ./...

# unit, sample and host tests on the test host (docs/testplan.md)
remote-test:
	scripts/remote-test.sh

remote-bench:
	scripts/remote-test.sh -test.run '^$$' -test.bench . -test.benchmem

# the CI end-to-end test (requirements CI-2), locally
e2e:
	docker compose -f e2e/docker-compose.yml up --build --exit-code-from e2e
