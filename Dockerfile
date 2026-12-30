FROM eclipse-temurin:17-jre-jammy AS java

FROM python:3.11-slim-bookworm

COPY --from=java /opt/java/openjdk /opt/java/openjdk
ENV JAVA_HOME=/opt/java/openjdk \
    PATH=/opt/java/openjdk/bin:$PATH \
    PYTHONUNBUFFERED=1

# Spark's start scripts call ps.
RUN apt-get update \
    && apt-get install --yes --no-install-recommends procps \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY pyproject.toml README.md LICENSE ./
COPY src ./src
COPY configs ./configs
COPY dashboard ./dashboard
COPY .streamlit ./.streamlit
RUN python -m pip install --no-cache-dir -e ".[dashboard]" \
    && useradd --create-home reconspark \
    && mkdir data \
    && chown reconspark data

USER reconspark
VOLUME /app/data
ENTRYPOINT ["python", "-m", "reconspark"]
CMD ["--help"]
