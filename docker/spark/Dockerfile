FROM apache/spark:3.5.3-python3

USER root

# pymongo is used to write each micro-batch into MongoDB (upsert).
# The checkpoint folder must belong to the `spark` user, otherwise Spark cannot write to it.
RUN (command -v pip3 >/dev/null 2>&1 || (apt-get update \
        && apt-get install -y --no-install-recommends python3-pip \
        && rm -rf /var/lib/apt/lists/*)) \
    && pip3 install --no-cache-dir --default-timeout=120 --retries 5 pymongo \
    && mkdir -p /checkpoints /tmp/.ivy \
    && chown -R spark:spark /checkpoints /tmp/.ivy

USER spark
