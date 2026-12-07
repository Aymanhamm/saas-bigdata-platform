#!/bin/bash
# Protocole de preuve de la Partie 5 (reprise apres arret), execute depuis l'hote (Git Bash).
# Le producteur doit deja tourner. Sorties dans results/.
export MSYS_NO_PATHCONV=1
R=/workspace/results
log() { echo "[$(date +%H:%M:%S)] $*"; }
start_pipeline() { docker exec -d jupyter sh -c "spark-submit /workspace/jobs/part5_pipeline.py > $R/part5_$1.log 2>&1"; }
silver_batches() { grep -c '"p5_silver"' "$(dirname "$0")/../results/part5_progress.jsonl" 2>/dev/null || echo 0; }

log "demarrage du pipeline"; start_pipeline run1
until docker exec mc mc ls local/lake/gold/kpi_city_10min/_delta_log/ 2>/dev/null | grep -q "00000000000000000001.json"; do sleep 20; done
log "Gold ecrit (version 1)"
docker exec jupyter spark-submit /workspace/jobs/part5_check.py --label 1_avant_arret > /dev/null 2>&1
docker exec mc sh /scripts/show_offsets.sh > "$(dirname "$0")/../results/part5_offsets_1_avant_arret.txt" 2>&1
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group orders-pipeline > "$(dirname "$0")/../results/part5_groups_1_avant_arret.txt" 2>&1
log "arret du pipeline (SIGINT = Ctrl+C)"; docker exec jupyter pkill -INT -f part5_pipeline.py
while docker exec jupyter pgrep -f part5_pipeline.py >/dev/null; do sleep 3; done
log "pipeline arrete ; le producteur continue 2 minutes"
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group orders-pipeline > "$(dirname "$0")/../results/part5_groups_2_pendant_arret.txt" 2>&1
sleep 120
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group orders-pipeline > "$(dirname "$0")/../results/part5_groups_3_avant_redemarrage.txt" 2>&1
n=$(silver_batches); log "redemarrage (batches silver deja faits : $n)"; start_pipeline run2
until [ "$(silver_batches)" -ge $((n + 3)) ]; do sleep 10; done
log "3 micro-batches apres reprise"
docker exec mc sh /scripts/show_offsets.sh > "$(dirname "$0")/../results/part5_offsets_4_apres_redemarrage.txt" 2>&1
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group orders-pipeline > "$(dirname "$0")/../results/part5_groups_4_apres_redemarrage.txt" 2>&1
docker exec jupyter spark-submit /workspace/jobs/part5_check.py --label 2_apres_redemarrage > /dev/null 2>&1
log "termine"
