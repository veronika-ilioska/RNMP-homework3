FROM apache/kafka:3.9.0 AS kafka
FROM eclipse-temurin:17-jdk-jammy

COPY --from=kafka /opt/kafka/libs/ /opt/kafka/libs/
COPY HealthAccuracy.java /opt/health/HealthAccuracy.java
RUN javac -cp '/opt/kafka/libs/*' -d /opt/health /opt/health/HealthAccuracy.java

ENTRYPOINT ["java", "-cp", "/opt/health:/opt/kafka/libs/*", "HealthAccuracy"]
