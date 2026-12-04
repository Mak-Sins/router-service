FROM maven:3.9.9-eclipse-temurin-21 AS build

WORKDIR /workspace

COPY pom.xml ./
RUN mvn -B dependency:go-offline

COPY src/main/ src/main/
RUN mvn -B -DskipTests package

FROM eclipse-temurin:21-jre-jammy AS runtime

WORKDIR /app

RUN groupadd --system --gid 10001 router \
	&& useradd --system --uid 10001 --gid router --home-dir /app --shell /usr/sbin/nologin router

COPY --from=build --chown=10001:10001 \
	/workspace/target/router-service-0.0.1-SNAPSHOT.jar /app/router-service.jar

USER 10001:10001

EXPOSE 8080

ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/router-service.jar"]
