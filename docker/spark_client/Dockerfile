# The bootcamp's PySpark image plus an SSH server, so that Airflow's SSHOperator can run jobs in it.
ARG BASE_IMAGE=veribilimiokulu/pyspark:4.1.4_python-3.12_java21
FROM ${BASE_IMAGE}
USER root
RUN apt-get update \
  && apt-get install -y --no-install-recommends openssh-server git python3-venv \
  && rm -rf /var/lib/apt/lists/* /etc/ssh/ssh_host_*
COPY entrypoint.sh /usr/local/bin/spark-client-entrypoint.sh
RUN chmod 755 /usr/local/bin/spark-client-entrypoint.sh
EXPOSE 22
ENTRYPOINT ["/usr/local/bin/spark-client-entrypoint.sh"]
