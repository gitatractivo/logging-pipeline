FROM golang:alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o consumer-app ./consumer/cmd

FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/consumer-app .
CMD ["./consumer-app"]
