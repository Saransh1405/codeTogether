FROM golang:1.22-alpine

Workdir /app

copy go.mod go.sum ./

run go mod download 

copy ..

RUN go build -o main .

EXPOSE 8080

CMD ["./main"]