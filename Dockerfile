# Build stage
FROM rust:bookworm AS builder
 
WORKDIR /app
COPY . .

# Install dependecies
# ENV PROTOC=/app/proto/bin/protoc
RUN apt update && apt install cmake protobuf-compiler -y && rm -rf /var/lib/apt/lists/*
RUN cargo build --release



# Final run stage
FROM debian:bookworm-slim AS runner

WORKDIR /app
RUN apt update && apt install openssl curl cron -y && rm -rf /var/lib/apt/lists/*
COPY --from=builder /app/target/release/solarpower-server /app/solarpower-server
COPY --from=builder /app/target/release/solarpower-alertas /app/solarpower-alertas
COPY --from=builder /app/target/release/solarpower-viagem /app/solarpower-viagem
COPY --from=builder /app/target/release/solarpower-macros /app/solarpower-macros
COPY --from=builder /app/target/release/solarpower-webhook /app/solarpower-webhook

RUN printf "*/2 * * * * /app/solarpower-viagem >> /proc/1/fd/1 2>&1\n\
*/4 * * * * /app/solarpower-macros >> /proc/1/fd/1 2>&1\n \
*/7 * * * * /app/solarpower-alertas >> /proc/1/fd/1 2>&1\n \
*/3 * * * * /app/solarpower-webhook >> /proc/1/fd/1 2>&1\n" \
> /etc/cron.d/solarpower \
&& chmod 0644 /etc/cron.d/solarpower \
&& crontab /etc/cron.d/solarpower


EXPOSE 9002
COPY .env /
COPY .env /app/
CMD ["/bin/bash", "-c", "service cron start & exec /app/solarpower-server"]