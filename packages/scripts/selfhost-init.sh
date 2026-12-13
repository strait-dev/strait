#!/bin/sh
set -e

ENV_FILE=".env.selfhost"

# --reset: wipe everything and start fresh.
if [ "$1" = "--reset" ]; then
    echo "Resetting self-hosted deployment..."
    docker compose --env-file .env.selfhost -f docker-compose.base.yml -f docker-compose.selfhost.yml --profile core --profile split --profile dashboard --profile observability down -v 2>/dev/null || true
    rm -f "$ENV_FILE"
    echo "Reset complete. Run this script again to generate new secrets."
    exit 0
fi

# Check prerequisites.
if ! docker info >/dev/null 2>&1; then
    echo "Error: Docker is not running. Start Docker and try again."
    exit 1
fi

if ! docker compose version >/dev/null 2>&1; then
    echo "Error: Docker Compose v2 is required but not found."
    echo "Install it: https://docs.docker.com/compose/install/"
    exit 1
fi

gen_hex() { head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n'; }
gen_base64() { head -c 32 /dev/urandom | base64 | tr -d '\n'; }

# Keep existing secrets, adding the ones this release needs. The database owner's
# password is not added: an existing database already has one.
if [ -f "$ENV_FILE" ]; then
    for name in STRAIT_APP_DB_PASSWORD STRAIT_PURGE_DB_PASSWORD STRAIT_DASHBOARD_DB_PASSWORD; do
        if ! grep -q "^${name}=" "$ENV_FILE"; then
            printf '\n%s=%s\n' "$name" "$(gen_hex)" >> "$ENV_FILE"
            echo "Added $name to $ENV_FILE"
        fi
    done
    echo "Secrets already exist at $ENV_FILE (use --reset to regenerate)."
    echo ""
    echo "Start Strait:"
    echo "  docker compose --env-file .env.selfhost -f docker-compose.base.yml -f docker-compose.selfhost.yml --profile core --profile dashboard up -d"
    echo ""
    echo "  Dashboard: http://localhost:3000"
    echo "  API:       http://localhost:8080/health"
    echo "  API docs:  http://localhost:8080/reference"
    exit 0
fi

echo "Generating secrets for Strait self-hosted deployment..."

INTERNAL_SECRET=$(gen_hex)
JWT_SIGNING_KEY=$(gen_hex)
ENCRYPTION_KEY=$(gen_base64)
SECRET_ENCRYPTION_KEY=$(gen_base64)
BETTER_AUTH_SECRET=$(gen_hex)
POSTGRES_PASSWORD=$(gen_hex)
STRAIT_APP_DB_PASSWORD=$(gen_hex)
STRAIT_PURGE_DB_PASSWORD=$(gen_hex)
STRAIT_DASHBOARD_DB_PASSWORD=$(gen_hex)

# The file holds every credential of the installation.
umask 077
cat > "$ENV_FILE" <<EOF
# Auto-generated secrets for Strait self-hosted deployment.
# Do NOT commit this file to version control.

# Strait API secrets
INTERNAL_SECRET=${INTERNAL_SECRET}
JWT_SIGNING_KEY=${JWT_SIGNING_KEY}
ENCRYPTION_KEY=${ENCRYPTION_KEY}
SECRET_ENCRYPTION_KEY=${SECRET_ENCRYPTION_KEY}

# Database passwords: the owner (migrations), the server's role, the role that
# deletes the audit log of purged projects, and the dashboard's role.
POSTGRES_PASSWORD=${POSTGRES_PASSWORD}
STRAIT_APP_DB_PASSWORD=${STRAIT_APP_DB_PASSWORD}
STRAIT_PURGE_DB_PASSWORD=${STRAIT_PURGE_DB_PASSWORD}
STRAIT_DASHBOARD_DB_PASSWORD=${STRAIT_DASHBOARD_DB_PASSWORD}

# Runtime sizing. These defaults fit a small single-host install.
WORKER_CONCURRENCY=25
DB_MAX_CONNS=50
DB_MIN_CONNS=10
REDIS_POOL_SIZE=30
REDIS_MIN_IDLE_CONNS=5

# Dashboard (Better Auth) secrets
BETTER_AUTH_SECRET=${BETTER_AUTH_SECRET}
EOF

echo "Secrets written to $ENV_FILE"
echo ""
echo "Next steps:"
echo "  docker compose --env-file .env.selfhost -f docker-compose.base.yml -f docker-compose.selfhost.yml --profile core --profile dashboard up -d"
echo ""
echo "  Dashboard: http://localhost:3000"
echo "  API:       http://localhost:8080/health"
echo "  API docs:  http://localhost:8080/reference"
