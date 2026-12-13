# One image per service: docker build --build-arg SERVICE=payment-service .
# The build stage is the same for all of them, so Docker runs it once.
FROM maven:3.9-eclipse-temurin-25 AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.m2 mvn -q -B package -DskipTests

FROM eclipse-temurin:25-jre
ARG SERVICE
WORKDIR /app
COPY --from=build /src/${SERVICE}/target/${SERVICE}-*.jar app.jar
RUN useradd --system app && mkdir logs && chown app logs
USER app
ENTRYPOINT ["java", "-jar", "app.jar"]
