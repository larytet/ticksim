# ticksim image for the end-to-end test (requirements CI-2): a static binary on a small base with a shell.
FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/ticksim ./cmd/ticksim

FROM alpine:3.21
COPY --from=build /out/ticksim /usr/local/bin/ticksim
COPY e2e/run.sh e2e/perf_floor /e2e/
ENTRYPOINT ["/e2e/run.sh"]
