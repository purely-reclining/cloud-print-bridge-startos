FROM python:3.12-slim-bookworm@sha256:44cf1793efa7c7a476bb0f2cff81443f4a072c90c1cb127e2924933daa3e8c64

RUN apt-get -o APT::Update::Error-Mode=any update \
    && DEBIAN_FRONTEND=noninteractive apt-get upgrade -y --with-new-pkgs \
    && apt-get install -y --no-install-recommends \
        ghostscript \
        libreoffice-core-nogui \
        libreoffice-writer-nogui \
        libreoffice-calc-nogui \
        libreoffice-impress-nogui \
        fonts-dejavu-core \
        fonts-liberation2 \
        fonts-crosextra-carlito \
        fonts-crosextra-caladea \
    && rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir Pillow==13.0.0 reportlab==5.1.3

# Every job is parsed by LibreOffice, Ghostscript and Pillow, so the worker runs
# unprivileged. StartOS ignores this image's USER; `main.ts` names the account.
RUN useradd --system --create-home --home-dir /home/cloudprint \
        --shell /usr/sbin/nologin cloudprint

WORKDIR /app

COPY app/worker.py /app/worker.py
COPY app/discover_printers.py /app/discover_printers.py

RUN chmod 0555 /app/worker.py /app/discover_printers.py

USER cloudprint

ENTRYPOINT ["python3", "/app/worker.py"]
