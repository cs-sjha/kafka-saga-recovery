# Project Thanos — verifier image (separate verifier mode).
# harbor-canary 7c0ea23920bc27d83a930c02e1511413
#
# Build context is tests/. Harbor does not upload tests/ into the verifier
# container, so this image must own /tests/* itself (COPY . /tests/) and must
# pre-create the parent directory of every declared artifact (/app/out).
FROM python:3.12-slim

WORKDIR /app

COPY . /tests/
RUN chmod +x /tests/test.sh \
    && mkdir -p /app/out

CMD ["bash", "/tests/test.sh"]
