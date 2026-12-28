# Use ARGs for versions
ARG SAMTOOLS_VERSION="1.24"
ARG FALCO_VERSION="2.0.1"
ARG PYTHON_VERSION_FOR_APP="3.13"

# -------- Mirror toggles (China vs rest of world) --------
# PyPI index for uv.
#   China:        --build-arg UV_DEFAULT_INDEX=https://pypi.tuna.tsinghua.edu.cn/simple
#   Rest of world (default): official PyPI
ARG UV_DEFAULT_INDEX="https://pypi.org/simple"

# APT mirror. Empty string uses the official Debian sources.
#   China:        --build-arg APT_MIRROR=mirrors.aliyun.com
#   Rest of world (default): (empty) official Debian
ARG APT_MIRROR=""

# Base URL prefix for GitHub source downloads. Useful for GitHub mirrors/proxies.
#   China example (GitHub proxy): --build-arg GH_BASEURL=https://ghproxy.com/
#   Rest of world (default):      direct github.com
ARG GH_BASEURL="https://github.com"

# Registry host for the uv launcher image (ghcr.io). Override for a China
# ghcr mirror that serves the same astral-sh/uv image, e.g.:
#   China:        --build-arg UV_IMAGE=ghcr.nju.edu.cn
#   Rest of world (default): ghcr.io (GitHub Actions / Docker Hub friendly)
ARG UV_IMAGE="ghcr.io"

# ----------- UV launcher stage -----------
# BuildKit does NOT support variable expansion in COPY --from, so we define a
# dedicated stage whose FROM uses the ARG (FROM supports global-scope ARGs).
# The host is controlled by UV_IMAGE (default ghcr.io; set to a China ghcr
# mirror like ghcr.nju.edu.cn to build fast from CN).
FROM ${UV_IMAGE}/astral-sh/uv:latest AS uv

# ----------- Builder Stage (Heavy) -----------
FROM python:3.13-slim-trixie AS builder

ARG SAMTOOLS_VERSION
ARG FALCO_VERSION
ARG PYTHON_VERSION_FOR_APP
ARG UV_DEFAULT_INDEX
ARG APT_MIRROR
ARG GH_BASEURL
ARG UV_IMAGE

ENV DEBIAN_FRONTEND=noninteractive

# PyPI index for uv (build environment)
ENV UV_DEFAULT_INDEX=${UV_DEFAULT_INDEX}

# Install build dependencies
# Configure APT mirror conditionally (leave official if APT_MIRROR empty)
RUN if [ -n "${APT_MIRROR}" ]; then \
        sed -i "s|deb.debian.org|${APT_MIRROR}|g" /etc/apt/sources.list.d/debian.sources; \
    fi && \
    apt-get update && \
    apt-get -y --no-install-recommends install \
    ca-certificates wget curl bzip2 unzip make gcc g++ pkg-config \
    zlib1g-dev libxml2-dev libbz2-dev liblzma-dev \
    git binutils && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# Install uv (from the uv stage whose FROM host is controlled by UV_IMAGE)
COPY --from=uv /uv /uvx /usr/local/bin/

# --- Single merged runtime environment -----------------------------------
# All pipeline Python libraries + bioinformatics CLI tools live in ONE venv,
# instead of a separate per-tool venv (`uv tool install`). Heavy shared deps
# (pysam ~75 MB, numpy ~58 MB, rich/click, ...) are therefore installed once.
# /opt/app_venv is kept as a symlink so existing default.yaml / entrypoint
# paths keep working unchanged.
ENV VENV_PATH=/opt/venv

# Core libraries + CLI tools (all in one env)
# NOTE: MultiQC was removed/replaced by the lightweight src/report_html.py.
# `polars` (regular dist, pinned): the only remaining src/*.py consumer is
# filter_sites.py; coralsnake >= 0.2 also declares a hard `polars` dep, so
# pin the regular dist - installing polars-lts-cpu alongside it would give
# two distributions providing the same `polars` module.
# The 0.0.73 wheel can mistake adapter-only reads for 5-prime primers.
RUN python${PYTHON_VERSION_FOR_APP} -m venv ${VENV_PATH} && \
    uv pip install --python ${VENV_PATH}/bin/python --no-cache \
        snakemake==9.26.1 markdup==0.0.29 \
        'cutseq @ https://github.com/y9c/cutseq/archive/1c841d2f270716c7e0302d8690425290df7668fc.tar.gz#sha256=dbf0ff32b3cb2e8679e7ce804924179749e47fc5e1e0baaf6d02def85cef9821' \
        countmut==0.3.4 bwa3==0.3.2 \
        prismalign==0.6.10 \
        coralsnake==0.3.4 \
        duckdb==1.5.5 polars==1.33.1 scipy==1.18.1 numpy==2.5.2 pysam==0.24.0 pyyaml==6.0.3 && \
    uv pip check --python ${VENV_PATH}/bin/python && \
    ${VENV_PATH}/bin/python -c 'import prismalign; from prismalign import seqops; from prismalign.backends.wfa2 import wrap; from coralsnake.tbam2gbam import project_group, transcript_lookup, reverse_md; assert prismalign.__version__ == "0.6.10" and reverse_md("3A5") == "5T3"' && \
    ${VENV_PATH}/bin/prismalign map --help > /dev/null && \
    for t in snakemake cutseq markdup countmut coralsnake prismalign; do \
        ln -s ${VENV_PATH}/bin/$t /usr/local/bin/$t; \
    done && \
    ln -s ${VENV_PATH} /opt/app_venv

# --- Build samtools/bgzip ---
WORKDIR /build/sources
RUN curl -L --http1.1 --retry 5 --retry-all-errors --retry-delay 5 ${GH_BASEURL}/samtools/samtools/releases/download/${SAMTOOLS_VERSION}/samtools-${SAMTOOLS_VERSION}.tar.bz2 -o samtools.tar.bz2 && \
    tar -xjvf samtools.tar.bz2 --strip-components 1 && \
    ./configure --without-curses && \
    make -j$(nproc) samtools && \
    strip samtools && \
    mv samtools /usr/local/bin/ && \
    rm -rf *

RUN curl -L --http1.1 --retry 5 --retry-all-errors --retry-delay 5 ${GH_BASEURL}/samtools/htslib/releases/download/${SAMTOOLS_VERSION}/htslib-${SAMTOOLS_VERSION}.tar.bz2 -o htslib.tar.bz2 && \
    tar -xjvf htslib.tar.bz2 --strip-components 1 && \
    ./configure && \
    make -j$(nproc) bgzip && \
    strip bgzip && \
    mv bgzip /usr/local/bin/ && \
    rm -rf *

# --- Build hisat3n from GitHub release (v0.1.23) ---
WORKDIR /build/hisat2
RUN curl -L --retry 5 --retry-all-errors --retry-delay 5 ${GH_BASEURL}/y9c/hisat2/archive/refs/tags/v0.1.23.tar.gz -o hisat2.tar.gz && \
    tar -xzvf hisat2.tar.gz --strip-components 1 && \
    make -j$(nproc) hisat2-align-s hisat2-build-s hisat2-inspect-s EXTRA_FLAGS="-static-libstdc++ -static-libgcc -mavx2" && \
    g++ -O3 -o hisat3n hisat2_wrapper.cpp -static-libstdc++ -static-libgcc && \
    strip hisat2-align-s hisat2-build-s hisat2-inspect-s hisat3n && \
    mv hisat2-align-s hisat2-build-s hisat2-inspect-s hisat3n /usr/local/bin/ && \
    ln -s /usr/local/bin/hisat3n /usr/local/bin/hisat-3n && \
    printf '%s\n' '#!/bin/sh' 'exec hisat3n build --3N "$@"' > /usr/local/bin/hisat-3n-build && \
    chmod 755 /usr/local/bin/hisat-3n-build && \
    rm -rf /build/hisat2

# --- Install falco (FastQC-style QC; v2+ ships as a prebuilt linux binary -
# no source build needed; x86-64, matching the ubuntu build runners) ---
WORKDIR /build/falco
RUN curl -L --retry 5 --retry-all-errors --retry-delay 5 ${GH_BASEURL}/smithlabcode/falco/releases/download/v${FALCO_VERSION}/falco-${FALCO_VERSION}-Linux.tar.gz -o falco.tar.gz && \
    tar -xzf falco.tar.gz --strip-components 2 -C /usr/local/bin falco-${FALCO_VERSION}-Linux/bin/falco && \
    chmod +x /usr/local/bin/falco && \
    rm -rf /build/falco

# Only the x86-64 Linux solver is used. Keep BLAS and other wheels intact.
RUN set -eu; \
    site=$("${VENV_PATH}/bin/python" -c 'import sysconfig; print(sysconfig.get_path("platlib"))'); \
    cbc="$site/pulp/solverdir/cbc"; \
    test -x "$cbc/linux/i64/cbc"; \
    rm -rf "$cbc/osx" "$cbc/win" "$cbc/linux/arm64" "$cbc/linux/i32"; \
    find "$site/pysam" -type f -name '*.so' -exec strip --strip-debug {} +; \
    find "$site/pysam" -type f -name '*.c' -delete; \
    find /opt -type d \( -name __pycache__ -o -name tests -o -name test -o -name docs -o -name doc -o -name examples \) -prune -exec rm -rf {} +; \
    rm -f /usr/local/bin/uv /usr/local/bin/uvx


# ----------- Final Stage -----------
FROM python:3.13-slim-trixie AS final

ENV DEBIAN_FRONTEND=noninteractive
LABEL org.opencontainers.image.title="LITMUS"
LABEL org.opencontainers.image.description="Library-aware RNA modification analysis from conversion sequencing"
ENV PYTHONDONTWRITEBYTECODE=1
ENV PIPELINE_HOME=/pipeline
ENV APP_VENV_PATH=/opt/app_venv
ENV PATH="${APP_VENV_PATH}/bin:/usr/local/bin:$PATH"

ARG APT_MIRROR
RUN if [ -n "${APT_MIRROR}" ]; then \
        sed -i "s|deb.debian.org|${APT_MIRROR}|g" /etc/apt/sources.list.d/debian.sources; \
    fi && \
    apt-get update && \
    apt-get -y --no-install-recommends install \
    ca-certificates libgomp1 libstdc++6 zlib1g libbz2-1.0 liblzma5 libcurl4t64 && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# Copy only necessary folders/bins from builder to keep size minimal
COPY --from=builder /opt /opt
COPY --from=builder /usr/local/bin /usr/local/bin

WORKDIR ${PIPELINE_HOME}
COPY ./src/ ${PIPELINE_HOME}/src/
COPY ./workflow/ ${PIPELINE_HOME}/workflow/
COPY ./Snakefile ./default.yaml ./docker/entrypoint ./VERSION ${PIPELINE_HOME}/

RUN chmod +x ${PIPELINE_HOME}/entrypoint && \
    find /usr/local/lib /opt -type d -name __pycache__ -prune -exec rm -rf {} + && \
    python -c 'import pulp; assert pulp.PULP_CBC_CMD(msg=False).available()'
# Exercise installed tools on synthetic data without shipping test files.
RUN --mount=type=bind,source=config.yaml,target=/pipeline/config.yaml \
    --mount=type=bind,source=config_ecoli.yaml,target=/pipeline/config_ecoli.yaml \
    --mount=type=bind,source=tests,target=/pipeline/tests \
    python -m tests

WORKDIR /workspace
ENTRYPOINT ["/pipeline/entrypoint"]
