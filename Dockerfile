# Stage 1: Build the shaded JAR
FROM maven:3.9.6-eclipse-temurin-21 AS builder
WORKDIR /app
COPY pom.xml .
COPY src ./src
RUN mvn clean package -DskipTests

# Stage 2: Minimal runtime image
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app
COPY --from=builder /app/target/ratelimiter-service-1.0-SNAPSHOT.jar app.jar
# Expose gRPC port (50051) and Dashboard port (8080)
EXPOSE 50051
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "app.jar"]
CMD ["server"]
