# Estágio 1: Build da aplicação Go
# Build context is the repository root (see docker-compose.yml)
FROM golang:1.25-alpine AS builder

WORKDIR /app

# copy go mod and sum files (they live at the repo root)
COPY go.mod go.sum ./
RUN go mod download

# copy entire source code into the container
COPY . .

# compile the binary optimized for Alpine Linux
RUN CGO_ENABLED=0 GOOS=linux go build -a -installsuffix cgo -o main ./ms_log_generator

# Stage 2: Final super lightweight image
FROM alpine:latest

WORKDIR /root/

# Add certificates (necessary for the notifier to make HTTPS calls)
RUN apk --no-cache add ca-certificates tzdata

# Copy only the compiled binary from stage 1
COPY --from=builder /app/main .

# Run the service
CMD ["./main"]
