FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /build
COPY pom.xml .
COPY src src
# Compiles, runs the tests and packages the jar.
RUN mvn -B -q package

FROM eclipse-temurin:21-jre
WORKDIR /app
COPY --from=build /build/target/producer.jar .
USER 1000
ENTRYPOINT ["java", "-jar", "producer.jar"]
