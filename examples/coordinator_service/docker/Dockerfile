# One image for the coordinator and the sample executor.
FROM python:3.12-slim

# The coordinator asks git which tracked files changed outside it.
RUN apt-get update && apt-get install -y --no-install-recommends git && rm -rf /var/lib/apt/lists/*

COPY pyproject.toml README.md LICENSE /package/
COPY src /package/src
# The extra brings the Postgres driver the executor writes its records with.
RUN pip install --no-cache-dir "/package[coherent-row]" && rm -rf /package
COPY examples/coordinator_service/executor.py examples/coordinator_service/healthy.py /app/

# Both containers run as one user: only the user that starts the coordinator can
# be its client. A new named volume takes over this directory's owner, its mode
# and its files, so the first start finds the policy, which it reads only once.
RUN useradd --uid 10001 --no-create-home --home-dir /nonexistent agents \
 && install -d -o agents -g agents -m 0700 /workspace /workspace/.coherence /workspace/policy \
 && echo 100 > /workspace/policy/refund-limit.txt \
 && echo '- "policy/**"' | tee /workspace/.coherence/tracked.yaml > /workspace/.coherence/strict_mode.yaml \
 && chown -R agents:agents /workspace
USER 10001:10001
WORKDIR /workspace
