FROM eclipse-temurin:21-jdk
WORKDIR /app
COPY src/DesignLedger.java /app/DesignLedger.java
ENV BIND_HOST=0.0.0.0
ENTRYPOINT ["java","/app/DesignLedger.java"]
