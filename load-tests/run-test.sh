#!/bin/bash
# Runs one load test from the laptop (Git Bash) and collects everything into ../results/.
#
#   source notes/aws-env.sh        # sets KEY, CONSUMER_IP, CLIENT_IP, SERVER_PRIVATE_IP
#   load-tests/run-test.sh <label> <threads> <swipes>
#   BATCH_SIZE=1000 FLUSH_INTERVAL_MS=1000 PREFETCH=2000 load-tests/run-test.sh b4 64 500000
#   CLIENT_JAVA_OPTS=-Xmx1400m load-tests/run-test.sh endurance 48 7400000   # client keeps every request in memory
#
# Steps: optional consumer config change -> restart consumer -> empty the tables -> start monitors
# -> run the client on the client EC2 (private IP, inside the VPC) -> stop monitors -> copy results -> plot.
set -eu
LABEL=${1:?label}; THREADS=${2:?threads}; SWIPES=${3:?swipes}
: "${KEY:?source notes/aws-env.sh first}" "${CONSUMER_IP:?}" "${CLIENT_IP:?}" "${SERVER_PRIVATE_IP:?}"
cd "$(dirname "$0")/.."
SSH="ssh -i $KEY -o BatchMode=yes"

# 1. Consumer settings for this run (only the ones given), then a restart so /health stats cover this run only
SETS=""
for V in BATCH_SIZE FLUSH_INTERVAL_MS PREFETCH WRITER_THREADS; do
  [ -n "${!V:-}" ] && SETS="$SETS -e s/^$V=.*/$V=${!V}/"
done
$SSH ec2-user@$CONSUMER_IP "
  [ -n '$SETS' ] && sed -i $SETS ~/consumer.env
  grep -E '^(BATCH_SIZE|FLUSH_INTERVAL_MS|PREFETCH|WRITER_THREADS)=' ~/consumer.env | tr '\n' ' '; echo
  sudo systemctl restart skitrak-consumer
  for i in \$(seq 1 30); do curl -sf localhost:8081/health > /dev/null && break; sleep 1; done
  # 2. empty the tables so the row count matches this run
  set -a; . ~/consumer.env; set +a
  PGHOST=\$DB_HOST PGPASSWORD=\$DB_PASS ~/database/setup.sh reset > /dev/null
  ~/monitoring/monitor.sh start $LABEL > /dev/null
  echo 'consumer restarted, tables emptied, monitors started'" | tee "results/$LABEL-config.txt"

# CPU and memory of the server and client hosts too (the monitors above run on the consumer host)
SERVER_IP=${SERVER_IP:?}
for H in "$SERVER_IP:server" "$CLIENT_IP:client"; do
  $SSH ec2-user@${H%%:*} "mkdir -p ~/results; nohup vmstat -t 5 > ~/results/$LABEL-${H##*:}-host-vmstat.log 2>&1 &"
done

# 3. client inside the VPC
echo "client: $THREADS threads, $SWIPES swipes -> http://$SERVER_PRIVATE_IP:8080/ski-servlet"
$SSH ec2-user@$CLIENT_IP "cd ~/client && java ${CLIENT_JAVA_OPTS:-} -jar target/client.jar \
  http://$SERVER_PRIVATE_IP:8080/ski-servlet $THREADS $SWIPES $LABEL > ~/results/$LABEL-output.txt 2>&1" || true

# 4. consumer stats for this run, stop monitors, copy everything back, plot
$SSH ec2-user@$CONSUMER_IP "curl -s localhost:8081/health > ~/results/$LABEL-health.json; ~/monitoring/monitor.sh stop > /dev/null"
for H in $SERVER_IP $CLIENT_IP; do $SSH ec2-user@$H "pkill vmstat || true"; done
scp -q -i "$KEY" "ec2-user@$CLIENT_IP:results/$LABEL-*" "ec2-user@$CONSUMER_IP:results/$LABEL-*" \
  "ec2-user@$SERVER_IP:results/$LABEL-*" results/
# CPU busy % = 100 - idle (vmstat column 15), only samples taken while the host was working
for R in server client consumer; do
  awk -v r=$R '$15 ~ /^[0-9]+$/ && $15<95 {b=100-$15; s+=b; n++; if (b>m) m=b}
    END {if (n) printf "%s host CPU busy: avg %.0f%%, peak %d%% (%d samples)\n", r, s/n, m, n}' \
    "results/$LABEL-$R-host-vmstat.log"
done
python monitoring/plot_run.py results "$LABEL" > /dev/null

grep -E "Failed swipes|^Main:|Overall throughput|Ingest latency|Persistence:" "results/$LABEL-output.txt" || tail -5 "results/$LABEL-output.txt"
cat "results/$LABEL-summary.txt"
echo "Dashboard: results/$LABEL-dashboard.png"
