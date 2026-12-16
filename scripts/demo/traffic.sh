#!/usr/bin/env bash
# Continues writing rows on the demo hub and spokes at a few ops per second.
#
# Usage: traffic.sh <container> <hub-db> <interval-seconds> <node:db>...
# Example: traffic.sh hubsync-demo-pg-56171 demo_hub 1 store-1:demo_store_1 ...
#
# Each iteration:
#   - on the hub: insert a product and rename the previous traffic product
#     (catalog channel, hub -> store);
#   - on the next spoke in round-robin order: insert a sale and update it
#     (trading channel, store -> hub).
# Every value namespaced "TRAFFIC" or keyed by time+counter so it never collides
# with the deliberately seeded demo rows. Errors are logged and the loop keeps
# going (for example while the demo is being torn down).
set -uo pipefail

if [ "$#" -lt 4 ]; then
  echo "usage: $0 <container> <hub-db> <interval-seconds> <node:db>..." >&2
  exit 2
fi

container="$1"
hub_db="$2"
interval="$3"
shift 3

pairs=("$@")

run_psql() {
  local db="$1" sql="$2"
  docker exec -i "$container" psql -v ON_ERROR_STOP=1 -U postgres -d "$db" -qAtc "$sql" >/dev/null
}

counter=0
last_sku=""

while :; do
  counter=$((counter + 1))
  ts=$(date +%s)

  # Hub-side catalog traffic: insert a product and rename the previous one.
  sku="TRAFFIC-${ts}-${counter}"
  hub_sql="INSERT INTO public.product (product_id, sku, name)
           VALUES (gen_random_uuid(), '${sku}', 'Traffic product ${counter}');"
  if [ -n "$last_sku" ]; then
    hub_sql="${hub_sql}
            UPDATE public.product
               SET name = 'Traffic product ${counter} updated'
             WHERE sku = '${last_sku}';"
  fi
  if ! run_psql "$hub_db" "$hub_sql"; then
    echo "traffic: hub write failed" >&2
  fi
  last_sku="$sku"

  # Spoke-side trading traffic, rotating over every spoke.
  count=${#pairs[@]}
  idx=$(( (counter - 1) % count ))
  pair="${pairs[$idx]}"
  node="${pair%%:*}"
  db="${pair#*:}"
  sale_id=$(( ts * 1000 + counter ))
  spoke_sql="INSERT INTO public.sale (site_id, sale_id, total, paid_at)
             VALUES ('${node}', ${sale_id}, ${counter} * 1250, now());
             UPDATE public.sale
                SET total = total + 1
              WHERE site_id = '${node}' AND sale_id = ${sale_id};"
  if ! run_psql "$db" "$spoke_sql"; then
    echo "traffic: spoke write failed on ${node}" >&2
  fi

  sleep "$interval"
done
