FROM golang:1.26 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -trimpath -o /out/yelken ./cmd/yelken \
 && CGO_ENABLED=0 go build -trimpath -o /out/yelken-load ./cmd/yelken-load

FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /out/yelken /out/yelken-load /
ENTRYPOINT ["/yelken"]
