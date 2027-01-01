# Runtime-only image (finding B2): target/app.jar is built on the host by `mvn package`, where the
# locally installed outbox library is visible. perf-runner checks the jar inside this image against
# perf-out/build-info.json before every run.
FROM eclipse-temurin:21.0.5_11-jre-alpine
WORKDIR /app
COPY target/app.jar app.jar
EXPOSE 8080
ENV JFR_SETTINGS=profile
ENTRYPOINT ["sh", "-c", "mkdir -p /perf-out/jfr && exec java -XX:+UseZGC -XX:MaxRAMPercentage=70 -XX:StartFlightRecording=filename=/perf-out/jfr/$(hostname).jfr,settings=${JFR_SETTINGS},dumponexit=true $JAVA_OPTS -jar app.jar"]
