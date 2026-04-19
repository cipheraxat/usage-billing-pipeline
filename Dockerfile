FROM golang:1.22-alpine AS build

WORKDIR /app
COPY go.mod ./
RUN go mod download || true
COPY . .
RUN go mod tidy && CGO_ENABLED=0 go build -o /pipeline ./cmd/pipeline

FROM alpine:3.19
RUN apk add --no-cache ca-certificates
COPY --from=build /pipeline /pipeline

EXPOSE 8081 2112
CMD ["/pipeline"]
