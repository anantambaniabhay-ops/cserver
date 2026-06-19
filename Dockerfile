FROM debian:bookworm AS build

RUN apt-get update && \
    apt-get install -y gcc libc6-dev

WORKDIR /src

COPY server.c .

RUN gcc server.c \
    -o server \
    -O3 \
    -flto \
    -pthread \
    -s

FROM debian:bookworm-slim

WORKDIR /app

COPY --from=build /src/server .

EXPOSE 8080

CMD ["./server","8080"]
