<#
  Raccourcis Windows pour tout le projet. Exemples :
    .\run.ps1 up              # construit et demarre la plateforme
    .\run.ps1 part1           # Partie 1
    .\run.ps1 history         # genere orders_history.jsonl et le copie dans lake/bronze/history/
    .\run.ps1 part2 ; .\run.ps1 part3
    .\run.ps1 producer        # (fenetre 1) flux Kafka a 20 evt/s
    .\run.ps1 part4 raw,bronze  # (fenetre 2)
    .\run.ps1 part5           # (fenetre 2) pipeline de production
    .\run.ps1 check avant_arret
    .\run.ps1 delta           # DESCRIBE HISTORY de la table Delta Gold
    .\run.ps1 groups          # kafka-consumer-groups --describe
    .\run.ps1 graph           # Partie 6 complete (generation + GraphFrames + GraphX + comparaison)
    .\run.ps1 export ; .\run.ps1 dashboard
    .\run.ps1 lake            # mc ls --recursive local/lake/
  Ajouter -Hold pour garder l'UI Spark (:4040) ouverte en fin de job batch (captures DAG).
#>
param(
  [Parameter(Mandatory = $true, Position = 0)][string]$Task,
  [Parameter(Position = 1)][string]$Arg = "",
  [switch]$Hold
)
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot
$holdEnv = @()
if ($Hold) { $holdEnv = @("-e", "HOLD_UI=1") }

function Submit([string]$script, [string[]]$extra = @()) {
  docker exec -it @holdEnv jupyter spark-submit $script @extra
}

switch ($Task) {
  "up" {
    docker compose up -d --build
    Write-Host "`nSpark Master : http://localhost:8090   MinIO : http://localhost:9001 (minioadmin/minioadmin)"
    Write-Host "Jupyter      : http://localhost:8888   History : http://localhost:18080   Spark UI (job en cours) : http://localhost:4040"
  }
  "down"     { docker compose down }
  "reset"    { docker compose down -v }          # efface aussi MinIO et les event logs
  "status"   { docker compose ps }
  "topic"    { docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders }
  "part1"    { Submit "/workspace/jobs/part1_cluster.py" }
  "history"  {
    docker exec jupyter python3 /workspace/producer/producer.py --mode file --n 50000 --out /workspace/data/orders_history.jsonl
    docker exec mc mc cp /data/orders_history.jsonl local/lake/bronze/history/orders_history.jsonl
  }
  "part2"    { Submit "/workspace/jobs/part2_rdd.py" }
  "part3"    { Submit "/workspace/jobs/part3_sql.py" }
  "producer" {
    $rate = if ($Arg) { $Arg } else { "20" }
    docker exec -it jupyter python3 /workspace/producer/producer.py --mode kafka --rate $rate --bootstrap kafka:9092
  }
  "part4"    {
    $q = if ($Arg) { $Arg } else { "raw,bronze,counts,watermark,late" }
    Submit "/workspace/jobs/part4_streaming.py" @("--queries", $q)
  }
  "part5"    { if ($Arg) { Submit "/workspace/jobs/part5_pipeline.py" @($Arg) } else { Submit "/workspace/jobs/part5_pipeline.py" } }
  "check"    {
    $label = if ($Arg) { $Arg } else { "check" }
    Submit "/workspace/jobs/part5_check.py" @("--label", $label)
  }
  "delta"    { if ($Arg) { Submit "/workspace/jobs/delta_history.py" @($Arg) } else { Submit "/workspace/jobs/delta_history.py" } }
  "groups"   {
    docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --list
    docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group orders-pipeline
  }
  "offsets"  { docker exec mc sh /scripts/show_offsets.sh $Arg }
  "graph"    {
    docker exec jupyter python3 /workspace/graph/generate_graph_data.py
    Submit "/workspace/graph/graphframes_analysis.py"
    docker exec -it jupyter spark-shell --master spark://spark-master:7077 --conf spark.ui.showConsoleProgress=false -i /workspace/graph/graphx_analysis.scala
    Submit "/workspace/graph/compare_degrees.py"
  }
  "graphx"   { docker exec -it jupyter spark-shell --master spark://spark-master:7077 --conf spark.ui.showConsoleProgress=false -i /workspace/graph/graphx_analysis.scala }
  "export"   { Submit "/workspace/jobs/export_dashboard.py" }
  "dashboard" {
    Push-Location dashboard
    if (-not (Test-Path node_modules)) { npm install }
    npm run dev
    Pop-Location
  }
  "lake"     { docker exec mc mc ls --recursive local/lake/ }
  default    { Write-Host "Tache inconnue : $Task. Voir l'en-tete de run.ps1." }
}
