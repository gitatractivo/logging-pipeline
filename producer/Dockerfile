FROM golang:alpine AS builder

WORKDIR /app

COPY go.mod go.sum ./
RUN go mod download

COPY . .

RUN CGO_ENABLED=0 GOOS=linux go build -o producer-app ./producer/cmd

FROM alpine:latest
WORKDIR /app
COPY --from=builder /app/producer-app .
CMD ["./producer-app"]
