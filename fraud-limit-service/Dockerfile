# Buoc 1: Build jar bang Maven + JDK 21
FROM maven:3.10.2-eclipse-temurin-27-alpine AS builder
WORKDIR /app

COPY pom.xml .
RUN mvn dependency:go-offline

COPY src ./src
RUN mvn clean package -DskipTests

# Buoc 2: Chay ung dung bang JRE nhe
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

COPY --from=builder /app/target/*.jar app.jar
EXPOSE 8084

ENTRYPOINT ["java", "-jar", "app.jar"]
