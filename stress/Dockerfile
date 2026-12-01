FROM golang:1.26.1-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY internal ./internal
COPY stress ./stress
ARG REVISION=unknown
RUN go test ./stress ./internal/... && go vet ./stress
RUN CGO_ENABLED=0 go build -ldflags="-X main.revision=${REVISION}" -o /stress ./stress

FROM alpine:3.23
RUN apk add --no-cache ca-certificates
WORKDIR /app
COPY --from=build /stress /app/stress
COPY stress/config.json /app/config.json
EXPOSE 8090
ENTRYPOINT ["/app/stress"]
