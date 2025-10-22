FROM bitnami/spark:3.4.1


USER root
WORKDIR /opt/src


# Copy job code
COPY twitter_trend.py /opt/src/twitter_trend.py
COPY run.sh /opt/src/run.sh
COPY requirements.txt /opt/requirements.txt
RUN chmod +x /opt/src/run.sh


# Install python deps if any (keeps default python)
RUN pip install --no-cache-dir -r /opt/src/requirements.txt || true


ENTRYPOINT ["/opt/app/entrypoint.sh"]