# 构建阶段
FROM golang:1.24-alpine AS build
WORKDIR /app
COPY go.mod ./
RUN go mod download
COPY . .
RUN go build -o producer .

# 运行阶段
FROM alpine:latest
WORKDIR /app
COPY --from=build /app/producer .
CMD ["./producer"]