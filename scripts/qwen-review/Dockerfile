FROM golang:1.27.4-bookworm
RUN GOBIN=/usr/local/bin go install honnef.co/go/tools/cmd/staticcheck@v0.8.2
WORKDIR /modules
COPY go.mod go.sum ./
RUN go mod download
