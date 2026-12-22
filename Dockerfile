# SPDX-License-Identifier: Apache-2.0
FROM python:3.11-slim-bookworm
RUN pip install --no-cache-dir uv==0.9.7 && uv pip install --system requests==2.31.0 toml==0.10.2 tabulate==0.9.0 rich==13.7.0
