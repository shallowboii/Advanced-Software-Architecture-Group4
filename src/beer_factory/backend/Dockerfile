# syntax=docker/dockerfile:1
# Build from src/beer_factory:
# docker build -f backend/Dockerfile -t beer-factory/backend:dev .
FROM maven:3.9.9-eclipse-temurin-17 AS build

# The heartbeat compatibility test compiles a C publisher fixture.
RUN apt-get update \
 && apt-get install -y --no-install-recommends build-essential \
 && rm -rf /var/lib/apt/lists/*

WORKDIR /build/backend
COPY backend/pom.xml ./
COPY backend/src/ ./src/
COPY machine_commons/ /build/machine_commons/
RUN --mount=type=cache,target=/root/.m2 \
    mvn -B -ntp test \
      org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies \
      -DincludeScope=runtime

FROM eclipse-temurin:17-jre-noble
WORKDIR /app
COPY --from=build /build/backend/target/classes/ ./classes/
COPY --from=build /build/backend/target/dependency/ ./lib/

# Service names match the Kubernetes manifests and can be overridden at runtime.
ENV KAFKA_BROKERS=kafka:9093 \
    MQTT_URI=tcp://rabbitmq:1883 \
    REDIS_HOST=redis
USER 10001:10001
ENTRYPOINT ["java", "-cp", "/app/classes:/app/lib/*"]
CMD ["scheduler.StarScheduler", "48"]
