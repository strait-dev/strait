#!/bin/sh
set -e

ENV_FILE=".env.selfhost"

# The file holds every credential of the installation, so only its owner reads it.
umask 077

# --reset: wipe everything and start fresh. The secrets are deleted only after the
# database is gone: a new file with other passwords cannot open the old database.
if [ "$1" = "--reset" ]; then
    echo "Resetting self-hosted deployment..."
    # Compose refuses the files while a required setting has no value, and a file
    # from an older release can lack one. Removing the stack uses none of the
    # values, so each gets a placeholder here.
    for name in $(grep -oE '\$\{[A-Z_]+:\?' docker-compose.selfhost.yml | sed 's/[^A-Z_]//g' | sort -u); do
        export "$name=unused"
    done
    if ! docker compose --env-file /dev/null -f docker-compose.base.yml -f docker-compose.selfhost.yml --profile core --profile split --profile dashboard --profile observability --profile analytics down -v; then
        echo "Error: Docker Compose could not remove the stack. $ENV_FILE is kept." >&2
        echo "Fix the error above and run this again." >&2
        exit 1
    fi
    # Compose only warns about a volume that something else still uses.
    if ! left=$(docker volume ls -q --filter label=com.docker.compose.project=strait --filter label=com.docker.compose.volume=pgdata); then
        echo "Error: cannot check that the database volume is gone. $ENV_FILE is kept." >&2
        exit 1
    fi
    if [ -n "$left" ]; then
        echo "Error: the database volume $left is still there. $ENV_FILE is kept." >&2
        echo "Remove the container that uses it and run this again." >&2
        exit 1
    fi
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

if ! command -v openssl >/dev/null 2>&1; then
    echo "Error: openssl is required to make the session key and was not found." >&2
    exit 1
fi

gen_hex() { head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n'; }
gen_base64() { head -c 32 /dev/urandom | base64 | tr -d '\n'; }

# has_value NAME: the file sets NAME to something other than an empty value.
has_value() { grep -Eq "^$1=[\"']?[^\"'[:space:]]" "$ENV_FILE"; }

# pem_value NAME: the PEM block of NAME, over several lines or on one line with \n.
pem_value() {
    awk -v name="$1" '
        index($0, name "=") == 1 { on = 1; $0 = substr($0, length(name) + 2); sub(/^["\047]/, "") }
        on { gsub(/\\n/, "\n"); sub(/["\047].*$/, ""); print }
        on && /-----END/ { exit }
    ' "$ENV_FILE"
}

# add_session_key: the key pair of the dashboard's session tokens. The dashboard
# signs with the private half and the API checks with the public one. A key that
# is there is kept, and the private key is never printed.
add_session_key() {
    if has_value OIDC_PRIVATE_KEY_PEM; then
        if has_value SESSION_PUBLIC_KEY_PEM; then
            return
        fi
        if ! public_key=$(pem_value OIDC_PRIVATE_KEY_PEM | openssl pkey -pubout 2>/dev/null); then
            echo "Error: OIDC_PRIVATE_KEY_PEM in $ENV_FILE is not a private key in PEM form." >&2
            echo "Correct it, or delete it and run this again for a new pair." >&2
            exit 1
        fi
        printf '\nSESSION_PUBLIC_KEY_PEM="%s"\n' "$public_key" >> "$ENV_FILE"
        echo "Added SESSION_PUBLIC_KEY_PEM to $ENV_FILE"
        return
    fi
    if has_value SESSION_PUBLIC_KEY_PEM; then
        echo "Error: $ENV_FILE has SESSION_PUBLIC_KEY_PEM but no OIDC_PRIVATE_KEY_PEM." >&2
        echo "Add the private key that belongs to it, or delete it and run this again for a new pair." >&2
        exit 1
    fi
    # printf is part of the shell, so the key shows in no list of processes.
    private_key=$(openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 2>/dev/null)
    public_key=$(printf '%s\n' "$private_key" | openssl pkey -pubout)
    printf '\n# The key pair of the session tokens: the dashboard signs, the API checks.\nOIDC_PRIVATE_KEY_PEM="%s"\nSESSION_PUBLIC_KEY_PEM="%s"\n' \
        "$private_key" "$public_key" >> "$ENV_FILE"
    echo "Added the session key pair to $ENV_FILE"
}

PROFILES="--profile core --profile dashboard"
if [ "$1" = "--analytics" ]; then
    PROFILES="$PROFILES --profile analytics"
fi

# --analytics: add the settings of the stack's ClickHouse. A setting the file
# already has is kept, so an installation with a ClickHouse of its own stays on it.
add_analytics() {
    if ! grep -q "^CLICKHOUSE_PASSWORD=" "$ENV_FILE"; then
        printf '\nCLICKHOUSE_PASSWORD=%s\n' "$(gen_hex)" >> "$ENV_FILE"
        echo "Added CLICKHOUSE_PASSWORD to $ENV_FILE"
    fi
    for name in CLICKHOUSE_ENABLED CLICKHOUSE_EXPORT_ENABLED; do
        if ! grep -q "^${name}=" "$ENV_FILE"; then
            printf '%s=true\n' "$name" >> "$ENV_FILE"
            echo "Added $name to $ENV_FILE"
        elif ! grep -q "^${name}=true" "$ENV_FILE"; then
            echo "Warning: $ENV_FILE sets $name to something other than true, so analytics stay off." >&2
        fi
    done
}

# Keep existing secrets, adding the ones this release needs. The database owner's
# password is not added: an existing database already has one.
if [ -f "$ENV_FILE" ]; then
    chmod 600 "$ENV_FILE"

    for name in STRAIT_APP_DB_PASSWORD STRAIT_PURGE_DB_PASSWORD STRAIT_DASHBOARD_DB_PASSWORD; do
        if ! grep -q "^${name}=" "$ENV_FILE"; then
            printf '\n%s=%s\n' "$name" "$(gen_hex)" >> "$ENV_FILE"
            echo "Added $name to $ENV_FILE"
        fi
    done

    # A file from an older release may predate SECRET_ENCRYPTION_KEY and used the
    # public compose fallback. Keep that key only as a decryption fallback for
    # data already written, then generate a unique key for new writes.
    if ! grep -q "^SECRET_ENCRYPTION_KEY=" "$ENV_FILE"; then
        if grep -q "^ENCRYPTION_KEY_OLD=" "$ENV_FILE"; then
            echo "Error: $ENV_FILE has ENCRYPTION_KEY_OLD but no SECRET_ENCRYPTION_KEY." >&2
            echo "Set SECRET_ENCRYPTION_KEY and append abcdef0123456789abcdef0123456789 to ENCRYPTION_KEY_OLD." >&2
            exit 1
        fi
        printf '\nSECRET_ENCRYPTION_KEY=%s\n' "$(gen_base64)" >> "$ENV_FILE"
        printf 'ENCRYPTION_KEY_OLD=abcdef0123456789abcdef0123456789\n' >> "$ENV_FILE"
        echo "Added SECRET_ENCRYPTION_KEY and legacy ENCRYPTION_KEY_OLD to $ENV_FILE"
    fi

    if ! grep -q "^BETTER_AUTH_SECRET=" "$ENV_FILE"; then
        printf '\nBETTER_AUTH_SECRET=%s\n' "$(gen_hex)" >> "$ENV_FILE"
        echo "Added BETTER_AUTH_SECRET to $ENV_FILE"
    fi

    for name in INTERNAL_SECRET JWT_SIGNING_KEY ENCRYPTION_KEY POSTGRES_PASSWORD; do
        if ! grep -q "^${name}=" "$ENV_FILE"; then
            echo "Error: $ENV_FILE is missing $name." >&2
            echo "Set $name to the value this installation already uses, or run with --reset to recreate the stack." >&2
            exit 1
        fi
    done

    add_session_key

    if [ "$1" = "--analytics" ]; then
        add_analytics
    fi

    echo "Secrets already exist at $ENV_FILE (use --reset to regenerate)."
    echo ""
    echo "Start Strait:"
    echo "  docker compose --env-file .env.selfhost -f docker-compose.base.yml -f docker-compose.selfhost.yml $PROFILES up -d"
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
add_session_key

if [ "$1" = "--analytics" ]; then
    add_analytics
fi

echo "Secrets written to $ENV_FILE"
echo ""
echo "Next steps:"
echo "  docker compose --env-file .env.selfhost -f docker-compose.base.yml -f docker-compose.selfhost.yml $PROFILES up -d"
echo ""
echo "  Dashboard: http://localhost:3000"
echo "  API:       http://localhost:8080/health"
echo "  API docs:  http://localhost:8080/reference"
