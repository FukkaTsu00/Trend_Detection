FROM apache/airflow:2.7.1

ARG DOCKER_CLI_VERSION=27.3.1

USER root

# The base image already ships curl and runs as uid airflow with gid 0 (root),
# so it can access root:root 0660 /var/run/docker.sock without extra packages.
# Docker CLI only (the host daemon is reached through the mounted socket).
RUN curl -fsSL -o /tmp/docker.tgz \
      "https://download.docker.com/linux/static/stable/x86_64/docker-${DOCKER_CLI_VERSION}.tgz" \
 && tar -xzf /tmp/docker.tgz -C /tmp \
 && install -m 0755 /tmp/docker/docker /usr/local/bin/docker \
 && rm -rf /tmp/docker /tmp/docker.tgz

# Dependencies needed by poll_youtube inside the Airflow container.
# Install system-wide (the base image sets PIP_USER, which writes to /root/.local).
RUN PIP_USER=0 python -m pip install --no-cache-dir \
      "psycopg[binary]==3.2.3" \
      "requests==2.32.3" \
      "python-dotenv==1.0.1" \
      "tenacity==8.5.0"

COPY --chown=airflow:root entrypoint.sh /usr/local/bin/airflow-entrypoint.sh
RUN chmod 0755 /usr/local/bin/airflow-entrypoint.sh

USER airflow
