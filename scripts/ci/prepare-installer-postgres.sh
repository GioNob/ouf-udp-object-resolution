#!/usr/bin/env bash
# Only for the disposable PostGIS service in module-ci. Never reuse a populated DB.
set -euo pipefail
umask 077
container=${1:?PostGIS service container required}
dir=${2:?private runner directory required}
port=${3:?published PostgreSQL port required}

admin() {
  docker exec -i "$container" psql -X -q -v ON_ERROR_STOP=1 -U ouf_udp -d postgres "$@"
}

# Keep the CA key on the runner. JDBC connects to the numeric JVM loopback.
openssl req -new -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=udp-installer-ci \
  -addext basicConstraints=critical,CA:TRUE -addext keyUsage=critical,keyCertSign,cRLSign \
  -keyout "$dir/ca.key" -out "$dir/ca.crt"
openssl req -new -newkey rsa:2048 -nodes -subj /CN=127.0.0.1 \
  -keyout "$dir/server.key" -out "$dir/server.csr"
cat > "$dir/server.ext" <<'EOF'
basicConstraints=critical,CA:FALSE
extendedKeyUsage=serverAuth
subjectAltName=IP:127.0.0.1,IP:::1
EOF
openssl x509 -req -in "$dir/server.csr" -CA "$dir/ca.crt" -CAkey "$dir/ca.key" \
  -CAcreateserial -days 1 -out "$dir/server.crt" -extfile "$dir/server.ext"
chmod 400 "$dir/ca.crt"
docker cp "$dir/server.crt" "$container:/tmp/server.crt"
docker cp "$dir/server.key" "$container:/tmp/server.key"
docker exec "$container" chown postgres:postgres /tmp/server.key /tmp/server.crt
docker exec "$container" chmod 600 /tmp/server.key
admin <<'SQL'
ALTER SYSTEM SET ssl_cert_file = '/tmp/server.crt';
ALTER SYSTEM SET ssl_key_file = '/tmp/server.key';
ALTER SYSTEM SET ssl = on;
SELECT pg_reload_conf();
SQL

python3 scripts/ci/r2d-grid-fixture.py "$dir/proj"
chmod 444 "$dir/proj/"{synthetic.gsb,manifest.json}
docker exec "$container" mkdir -p /opt/ouf/proj
for file in synthetic.gsb manifest.json; do
  docker cp "$dir/proj/$file" "$container:/opt/ouf/proj/$file"
done
(cd "$dir/proj" && sha256sum synthetic.gsb manifest.json) |
  docker exec -i -w /opt/ouf/proj "$container" sha256sum -c -
digest=$(sha256sum "$dir/proj/manifest.json" | cut -d' ' -f1)
[[ $(admin -Atc 'SHOW ssl') == on ]]

prepare_pair() {
  local suite=$1
  local db=udp_install_test_${suite} negative=udp_install_test_${suite}_no_crypto
  local migrator=udp_install_${suite}_migration app=udp_install_${suite}_app
  local migration_password app_password
  migration_password=$(openssl rand -hex 32)
  app_password=$(openssl rand -hex 32)

  admin <<SQL
CREATE ROLE $migrator LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE ROLE $app LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE;
CREATE DATABASE $db TEMPLATE template0;
CREATE DATABASE $negative TEMPLATE template0;
REVOKE ALL ON DATABASE $db, $negative FROM PUBLIC;
GRANT CONNECT, CREATE ON DATABASE $db TO $migrator;
GRANT CONNECT ON DATABASE $db, $negative TO $app;
ALTER DATABASE $db SET ouf.proj_manifest_sha256 = 'sha256:$digest';
\connect $db
CREATE EXTENSION postgis;
CREATE EXTENSION pgcrypto;
CREATE SCHEMA ouf_udp AUTHORIZATION $migrator;
GRANT USAGE ON SCHEMA ouf_udp TO $app;
ALTER DEFAULT PRIVILEGES FOR ROLE $migrator IN SCHEMA ouf_udp
  GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO $app;
ALTER DEFAULT PRIVILEGES FOR ROLE $migrator IN SCHEMA ouf_udp
  GRANT USAGE, SELECT ON SEQUENCES TO $app;
\connect $negative
CREATE EXTENSION postgis;
CREATE SCHEMA ouf_udp;
GRANT USAGE ON SCHEMA ouf_udp TO $app;
SQL
  # psql hashes the password client-side. No literal in SQL, argv or environment.
  printf '%s\n%s\n' "$migration_password" "$migration_password" | admin -c "\\password $migrator"
  printf '%s\n%s\n' "$app_password" "$app_password" | admin -c "\\password $app"
  cat > "$dir/$suite.properties" <<EOF
port=$port
name=$db
missingExtensionName=$negative
migrationUser=$migrator
migrationPassword=$migration_password
appUser=$app
appPassword=$app_password
sslrootcert=$dir/ca.crt
manifest=$dir/proj/manifest.json
EOF
  chmod 400 "$dir/$suite.properties"
}

prepare_pair focused
prepare_pair regression
