FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates passwd python3 python3-venv python3-pip python3-gdal python3-psycopg \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/mosidi-build
COPY pyproject.toml ./
COPY src ./src
COPY LICENSE-APACHE-2.0 /usr/share/doc/mosidi-importservice/LICENSE-APACHE-2.0
COPY THIRD_PARTY.md /usr/share/doc/mosidi-importservice/THIRD_PARTY.md
COPY third_party/inflate64-1.0.4 /usr/share/doc/mosidi-importservice/inflate64-1.0.4
RUN python3 -m venv --system-site-packages /opt/mosidi-venv \
    && /opt/mosidi-venv/bin/python -m pip install --no-cache-dir . \
    && /opt/mosidi-venv/bin/python -c "from osgeo import ogr, osr; import inflate64, psycopg; assert ogr.GetDriverCount() > 0" \
    && groupadd --system --gid 10001 mosidi \
    && useradd --system --uid 10001 --gid 10001 --no-create-home mosidi \
    && install -d -o 10001 -g 10001 /data/work

USER 10001:10001
WORKDIR /data/work
ENTRYPOINT ["/opt/mosidi-venv/bin/mosidi-wfs"]
CMD ["--help"]
