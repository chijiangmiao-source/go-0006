FROM golang:1.25.6 AS build
ENV GOTOOLCHAIN=local
WORKDIR /src
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN go build ./...
RUN CGO_ENABLED=0 go build -o /out/seed-lot-release-lineage ./cmd/seed-lot-release-lineage

FROM golang:1.25.6
ENV GOTOOLCHAIN=local
WORKDIR /app
COPY --from=build /out/seed-lot-release-lineage /app/seed-lot-release-lineage
EXPOSE 8080
ENTRYPOINT ["/app/seed-lot-release-lineage"]
