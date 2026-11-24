# Runtime image for the catalog-scaling benchmark: the same base and
# entrypoint as server/Dockerfile's runtime stage, but it copies a
# distribution built on the host (`./gradlew :installDist`). The local
# Docker VM is too small for the Kotlin compiler; the bytes the server
# runs are identical, and the run manifest records the source commit.
FROM eclipse-temurin:25-jre-noble
RUN useradd --system --uid 10001 hoglake
COPY server-dist/ /app/
USER 10001
EXPOSE 8080
ENTRYPOINT ["/app/bin/hoglake-server"]
