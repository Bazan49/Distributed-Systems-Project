# One image for every node and every device of the cluster.
#
#   docker build -f deploy/Dockerfile -t p08 .
#   docker run --rm p08 node --node node-1
#
# The first word says what the container runs (deploy/entrypoint.sh):
# ``node``, ``device`` or any other command. Inside the image,
# config/cluster.json is config/docker.json: every node is reached by its
# container's name on port 7000, and the data and logs live in /data, the
# container's volume.

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_ROOT_USER_ACTION=ignore

WORKDIR /app

# The dependencies go first, so a change in the code does not install them
# again. Their versions come from pyproject.toml. Ray is left out: no node or
# device uses it.
COPY pyproject.toml ./
RUN python -c "import tomllib; deps = tomllib.load(open('pyproject.toml', 'rb'))['project']['dependencies']; print('\n'.join(d for d in deps if not d.startswith('ray')))" > requirements.txt \
    && pip install -r requirements.txt \
    && rm requirements.txt

COPY source ./source
COPY config/docker.json ./config/cluster.json
COPY --chmod=0755 deploy/entrypoint.sh /usr/local/bin/p08

# The programs run as a user with no privileges, who can write in /data and
# not in the code.
RUN useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin p08 \
    && mkdir /data \
    && chown p08:p08 /data
USER p08
VOLUME /data

EXPOSE 7000
ENTRYPOINT ["p08"]
CMD ["--help"]
