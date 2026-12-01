#!/usr/bin/env bash
#
# Container contract of the consumer image: Artemis -> consumer -> Mailpit on a disposable Docker
# network, with the checks of the Java consumer's scripts/native-smoke.sh (3.6.0) and more.
#
# Usage: scripts/container-smoke.sh [image]   (default: jms-email-consumer-rs:local)
#        SMOKE_ECS=true scripts/container-smoke.sh IMAGE   (ECS JSON logs, as on the server)
#
# Publishes with the Artemis CLI (core JMS text messages with the `_awesome_` type id, as the
# backend sends them):
#   1. the contract fixture tests/fixtures/email-jms-contract.json (fully qualified type id)
#      -> delivered with the producer's subject and body unchanged
#   2. a GENERIC message (short `EmailDTO` type id)  -> subject/body passed through
#   3. an unknown template value                     -> delivered as GENERIC
#   4. a body that is not JSON                       -> seven deliveries, then the DLQ queue
#   5. a sentinel                                    -> the listener keeps consuming in order
# Then checks health (UP, DOWN while Mailpit is stopped), the in-image healthcheck command, the
# Prometheus scrape, a broker restart (the listener reconnects and delivers again) and reports
# startup time, image size and memory. Requires docker, curl and python3 on the host.

set -euo pipefail

image="${1:-jms-email-consumer-rs:local}"
ecs="${SMOKE_ECS:-false}"
repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
fixture="${repo_root}/tests/fixtures/email-jms-contract.json"
run_id="${GITHUB_RUN_ID:-local}-$$"
network="consumer-rs-smoke-${run_id}"
broker="consumer-rs-smoke-broker-${run_id}"
mailpit="consumer-rs-smoke-mailpit-${run_id}"
consumer="consumer-rs-smoke-app-${run_id}"

artemis_image="apache/artemis:2.55.0@sha256:a192eee9c46e6352625ca9dbf0beebe4a34c363111c628bbb10c4aff1227341d"
mailpit_image="axllent/mailpit:v1.30.0@sha256:0059ef81e492a7192af3816281eed6859eb078bd7bdc58b76757c13e10e53a7d"

cleanup() {
  local status=$?
  if [[ $status -ne 0 ]]; then
    echo "Smoke test failed; consumer logs follow." >&2
    docker logs "$consumer" 2>&1 | tail -100 >&2 || true
  fi
  docker rm -f "$consumer" "$mailpit" "$broker" >/dev/null 2>&1 || true
  docker network rm "$network" >/dev/null 2>&1 || true
  exit "$status"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*" >&2
  exit 1
}

artemis() {
  docker exec "$broker" /var/lib/artemis-instance/bin/artemis "$@" \
    --url tcp://localhost:61616 --user admin --password admin
}

publish() {
  local payload="$1" type_id="$2"
  artemis producer --destination queue://email --message-count 1 --message "$payload" \
    --properties "[{\"type\":\"string\",\"key\":\"_awesome_\",\"value\":\"${type_id}\"}]" \
    --silent >/dev/null 2>&1
}

# Messages waiting in a queue (`queue stat` column MESSAGE_COUNT).
queue_count() {
  artemis queue stat --queueName "$1" 2>/dev/null | awk -F'|' -v q="$1" '$2 ~ "^"q" *$" { gsub(/ /, "", $5); print $5 }'
}
queue_consumers() {
  artemis queue stat --queueName "$1" 2>/dev/null | awk -F'|' -v q="$1" '$2 ~ "^"q" *$" { gsub(/ /, "", $4); print $4 }'
}

wait_until() {  # seconds description command...
  local seconds="$1" description="$2"; shift 2
  for _ in $(seq 1 "$((seconds * 2))"); do
    if "$@"; then return 0; fi
    sleep 0.5
  done
  fail "$description"
}

health_code() {
  curl --silent --output /dev/null --write-out '%{http_code}' --max-time 10 "${consumer_url}/actuator/health" || true
}

docker network create "$network" >/dev/null
docker run --detach --name "$broker" --network "$network" --network-alias activemq \
  --env ARTEMIS_USER=admin --env ARTEMIS_PASSWORD=admin --env ANONYMOUS_LOGIN=false \
  --env 'EXTRA_ARGS=--http-host 0.0.0.0 --relax-jolokia --no-autotune' \
  "$artemis_image" >/dev/null
docker run --detach --name "$mailpit" --network "$network" --network-alias mailpit \
  --publish 127.0.0.1::8025 --env MP_DISABLE_VERSION_CHECK=true \
  "$mailpit_image" >/dev/null
mailpit_url="http://$(docker port "$mailpit" 8025/tcp | head -n1)"

broker_ready() { artemis queue stat >/dev/null 2>&1; }
wait_until 120 "Artemis did not become ready" broker_ready

log_env=()
[[ "$ecs" == true ]] && log_env=(--env LOGGING_STRUCTURED_FORMAT_CONSOLE=ecs)
# Compose passes the Java image's heap flag on the server; the binary ignores it.
docker run --detach --name "$consumer" --network "$network" --memory 160m \
  --publish 127.0.0.1::4002 \
  --env SPRING_ACTIVEMQ_BROKER_URL=tcp://activemq:61616 \
  --env SPRING_ACTIVEMQ_USER=admin \
  --env SPRING_ACTIVEMQ_PASSWORD=admin \
  --env SPRING_MAIL_HOST=mailpit \
  --env SPRING_MAIL_PORT=1025 \
  ${log_env[@]+"${log_env[@]}"} \
  "$image" -Xmx64m >/dev/null
consumer_url="http://$(docker port "$consumer" 4002/tcp | head -n1)"

listening() { docker logs "$consumer" 2>&1 | grep -q "Listening on queue 'email'"; }
wait_until 30 "the consumer did not attach to the email queue" listening
started_line="$(docker logs "$consumer" 2>&1 | grep -m1 'Started consumer in' || true)"
startup="$(sed -E 's/.*Started consumer in ([0-9.]+) seconds.*/\1/' <<<"$started_line")"

contract_payload="$(python3 -c 'import json,sys; print(json.dumps(json.load(open(sys.argv[1]))["payload"]))' "$fixture")"
contract_type_id="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["typeId"])' "$fixture")"

publish "$contract_payload" "$contract_type_id"
publish '{"to":"generic@example.test","subject":"Smoke generic","message":"Generic body from the smoke test","template":"GENERIC","properties":{}}' EmailDTO
publish '{"to":"unknown-template@example.test","subject":"Smoke unknown template","message":"Unknown template delivered as GENERIC","template":"NOT_A_TEMPLATE","properties":{}}' EmailDTO
publish 'not json' EmailDTO
publish '{"to":"sentinel@example.test","subject":"Smoke sentinel","message":"Delivered after the rejected message","template":"GENERIC"}' EmailDTO

python3 - "$mailpit_url" "$fixture" <<'PY'
import json, sys, time, urllib.request

base, fixture = sys.argv[1], sys.argv[2]
payload = json.load(open(fixture))["payload"]
expected = {
    payload["subject"]: (payload["to"], payload["message"]),
    "Smoke generic": ("generic@example.test", "Generic body from the smoke test"),
    "Smoke unknown template": ("unknown-template@example.test", "Unknown template delivered as GENERIC"),
    "Smoke sentinel": ("sentinel@example.test", "Delivered after the rejected message"),
}

def get(path):
    with urllib.request.urlopen(base + path, timeout=5) as response:
        return json.load(response)

messages = []
for _ in range(60):
    messages = get("/api/v1/messages").get("messages", [])
    if set(expected) <= {m.get("Subject") for m in messages}:
        break
    time.sleep(1)
else:
    raise SystemExit(f"FAIL: Mailpit subjects {[m.get('Subject') for m in messages]}, expected {sorted(expected)}")
if len(messages) != len(expected):
    raise SystemExit(f"FAIL: expected exactly {len(expected)} emails, got {[m['Subject'] for m in messages]}")

ordered = [m["Subject"] for m in sorted(messages, key=lambda m: m["Created"])]
if ordered != list(expected):
    raise SystemExit(f"FAIL: delivery order {ordered}, expected {list(expected)}")
for message in messages:
    recipient, body = expected[message["Subject"]]
    recipients = [to.get("Address") for to in message.get("To", [])]
    if recipients != [recipient]:
        raise SystemExit(f"FAIL: {message['Subject']!r} went to {recipients}, expected [{recipient}]")
    sender = message.get("From", {}).get("Address")
    if sender != "awesome@testing.com":
        raise SystemExit(f"FAIL: {message['Subject']!r} sent from {sender}")
    text = get("/api/v1/message/" + message["ID"])["Text"]
    # The text as the producer rendered it; SMTP ends the last line with CRLF, as JavaMail did.
    if text != body.replace("\n", "\r\n") + "\r\n":
        raise SystemExit(f"FAIL: {message['Subject']!r} body changed: {text!r}")

print("Mailpit received:")
for subject in ordered:
    print(f"  - {subject} -> {expected[subject][0]}")
PY

dead_lettered() { [[ "$(queue_count DLQ)" == 1 ]]; }
wait_until 10 "the poison message is not in DLQ (count $(queue_count DLQ))" dead_lettered
[[ "$(queue_count email)" == 0 ]] || fail "the email queue is not empty"
logs="$(docker logs "$consumer" 2>&1)"
grep -q 'Sent GENERIC email to unknown-template@example.test' <<<"$logs" \
  || fail "unknown template was not sent as GENERIC"
attempts="$(grep -c 'Email delivery [0-9] of 7 failed' <<<"$logs" || true)"
[[ "$attempts" == 7 ]] || fail "expected 7 failed deliveries of the poison message, saw $attempts"
grep -q 'Email delivery 7 of 7 failed, moving the message to the dead-letter queue' <<<"$logs" \
  || fail "the last delivery did not dead-letter the message"
if [[ "$ecs" == true ]]; then
  python3 -c '
import json, sys
for line in sys.stdin:
    record = json.loads(line)
    assert record["service"]["name"] == "consumer" and "@timestamp" in record and "message" in record, line
' <<<"$logs" || fail "not every log line is an ECS JSON object"
fi

health="$(curl --silent --fail "${consumer_url}/actuator/health")" || fail "actuator health unreachable"
[[ "$health" == '{"groups":["liveness","readiness"],"status":"UP"}' ]] || fail "actuator health is not UP: $health"
docker exec "$consumer" /jms-email-consumer-rs healthcheck || fail "the in-image healthcheck command failed"
image_healthy() { [[ "$(docker inspect -f '{{.State.Health.Status}}' "$consumer")" == healthy ]]; }
wait_until 40 "the image HEALTHCHECK did not report healthy" image_healthy
scrape="$(curl --silent --fail "${consumer_url}/actuator/prometheus")" || fail "prometheus endpoint unreachable"
for series in '^application_ready_time_seconds ' '^consumer_emails_sent_total\{template="GENERIC"\} 3$' \
              '^consumer_emails_dead_lettered_total 1$' '^consumer_broker_connected 1$'; do
  grep -Eq "$series" <<<"$scrape" || fail "prometheus lacks $series"
done

docker stop "$mailpit" >/dev/null
mail_down() { [[ "$(health_code)" == 503 ]]; }
wait_until 20 "health is not DOWN while Mailpit is stopped" mail_down
docker start "$mailpit" >/dev/null
mail_up() { [[ "$(health_code)" == 200 ]]; }
wait_until 30 "health did not recover after Mailpit restarted" mail_up
mailpit_url="http://$(docker port "$mailpit" 8025/tcp | head -n1)"

docker restart "$broker" >/dev/null
wait_until 120 "Artemis did not come back" broker_ready
reattached() { [[ "$(queue_consumers email)" == 1 ]]; }
wait_until 60 "the consumer did not reattach after the broker restart" reattached
publish '{"to":"after-restart@example.test","subject":"Smoke after broker restart","message":"Reconnected"}' EmailDTO
after_restart() {
  curl --silent "${mailpit_url}/api/v1/search?query=subject:%22Smoke%20after%20broker%20restart%22" \
    | python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin).get("messages_count", 0) == 1 else 1)'
}
wait_until 30 "no email after the broker restart" after_restart
[[ "$(docker inspect -f '{{.State.Running}}' "$consumer")" == true ]] || fail "consumer is no longer running"
[[ "$(docker inspect -f '{{.RestartCount}}' "$consumer")" == 0 ]] || fail "consumer restarted"

memory="$(docker stats --no-stream --format '{{.MemUsage}}' "$consumer")"
size_bytes="$(docker image inspect --format '{{.Size}}' "$image")"
echo "Smoke test passed for ${image} (ECS logs: ${ecs})"
echo "  startup: ${startup}s"
echo "  image size: $((size_bytes / 1024 / 1024)) MiB"
echo "  memory after traffic (docker stats): ${memory}"
