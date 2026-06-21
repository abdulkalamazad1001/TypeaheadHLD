# Shared image for the App Nodes, Load Balancer and Seeder.
# The runtime `command` is chosen per-service in docker-compose.yml.
FROM oven/bun:1

WORKDIR /app

# No dependencies to install — the app uses only Bun's built-in APIs
# (Bun.serve, Bun.RedisClient, Bun.sql), so there is no install step or lockfile.
# Just copy the source, frontend and the seed dataset.
COPY . .

# App nodes listen here inside the container (compose sets PORT/SHARD_ID).
EXPOSE 3000
