# echo-backend — a stand-in upstream for load-testing the host application.
#
# Build from the gatecast directory:
#   docker build -f load/Dockerfile -t gatecast/echo-backend:1.0.0 .
#
# Deliberately NOT a multi-stage build with a compile step: the server imports
# nothing outside `node:*`, so there is nothing to install and nothing to bundle.
# Node strips the types at load time. The whole image is the base plus one file.
FROM node:22-alpine

# 22.18+ is required: `--experimental-strip-types` is what runs the .ts file
# directly, with no build step and no tsx.
WORKDIR /app

# Fail the BUILD, not the first deploy, if the base image cannot strip types.
# `--experimental-strip-types` landed in 22.6; the floating `22-alpine` tag moves,
# and a base that lost it would otherwise produce an image that crashes on start
# with a syntax error in a file that is perfectly valid TypeScript.
RUN printf 'const n: number = 1;\nif (n !== 1) process.exit(1);\n' > /tmp/probe.ts \
 && node --experimental-strip-types /tmp/probe.ts \
 && rm /tmp/probe.ts

COPY load/echo-backend.ts ./echo-backend.ts

# Never root. Nothing here needs it, and this runs alongside real workloads.
USER node

ENV ECHO_PORT=4010
EXPOSE 4010

# Defaults chosen to be INERT: no delay, no error rate, no publishing. A load
# test sets what it wants; an image that quietly injects latency or pushes to a
# proxy the moment it starts is a trap for whoever finds it running later.
ENV ECHO_DELAY_MS=0 \
    ECHO_JITTER_MS=0 \
    ECHO_TAIL_MS=0 \
    ECHO_BODY_BYTES=0 \
    ECHO_ERROR_RATE=0 \
    ECHO_PUBLISH_RATE=0

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD node -e "fetch('http://127.0.0.1:'+(process.env.ECHO_PORT||4010)+'/__health').then(r=>process.exit(r.ok?0:1)).catch(()=>process.exit(1))"

ENTRYPOINT ["node", "--experimental-strip-types", "/app/echo-backend.ts"]
