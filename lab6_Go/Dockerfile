# Сборка и прогон решения лабораторной №6.
#   docker build -t pp-lab6-go .
#   docker run --rm pp-lab6-go info
FROM golang:1.24-bookworm AS build

WORKDIR /src
COPY . .
RUN go vet ./... \
 && go test ./... \
 && go test -race ./... \
 && go build -race -o /out/harness-race ./cmd/harness \
 && /out/harness-race stress 4 4 20000 \
 && CGO_ENABLED=0 go build -o /out/harness ./cmd/harness

FROM gcr.io/distroless/static-debian12
COPY --from=build /out/harness /harness
ENTRYPOINT ["/harness"]
CMD ["info"]
