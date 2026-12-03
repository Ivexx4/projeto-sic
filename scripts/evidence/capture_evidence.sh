#!/usr/bin/env bash
# Captura de evidências para um experimento da Parte E (E1..E4).
#
# Uso:
#   bash scripts/evidence/capture_evidence.sh E1 [serviço1 [serviço2 ...]]
#
# Cria evidence/E<id>/comandos.txt, evidence/E<id>/logs_<serviço>.txt e
# evidence/E<id>/verify.json (saída de verify --seed 2026 --json).
#
# Corra a partir da pasta student/. Requer docker compose no PATH e a stack
# já levantada.

set -euo pipefail

EXP="${1:?Uso: capture_evidence.sh E1|E2|E3|E4 [serviço ...]}"
shift || true

case "$EXP" in
  E1|E2|E3|E4) ;;
  *) echo "Experimento inválido: $EXP (use E1, E2, E3 ou E4)" >&2; exit 2 ;;
esac

DIR="evidence/$EXP"
mkdir -p "$DIR"

# Serviços por defeito por experimento (se o utilizador não passar nenhum)
if [ "$#" -eq 0 ]; then
  case "$EXP" in
    E1) SERVICES=(scoring-engine kafka) ;;
    E2) SERVICES=(telegraf-ingest influxdb3-core kafka) ;;
    E3) SERVICES=(scoring-engine kafka) ;;
    E4) SERVICES=(scoring-engine kafka) ;;
  esac
else
  SERVICES=("$@")
fi

OUT="$DIR/commands.txt"
{
  echo "=== Captura de evidências — experimento $EXP ==="
  echo "Data (UTC): $(date -u +"%Y-%m-%dT%H:%M:%SZ")"
  echo "Diretório: $(pwd)"
  echo ""
  echo "--- docker compose ps -a ---"
  docker compose ps -a
  echo ""
  for svc in "${SERVICES[@]}"; do
    echo "--- docker compose logs --tail=300 $svc ---"
    docker compose logs --tail=300 "$svc" || true
    echo ""
  done
} > "$OUT"

# Logs individuais por serviço (fáceis de ler no relatório)
for svc in "${SERVICES[@]}"; do
  docker compose logs --tail=300 "$svc" > "$DIR/logs_${svc}.txt" 2>&1 || true
done

# Verificação após o heat
echo "--- docker compose --profile tools run --rm verify --seed 2026 --json ---" >> "$OUT"
if docker compose --profile tools run --rm verify --seed 2026 --json > "$DIR/verify.json" 2>&1; then
  echo "verify: exit 0 (todos os checks duros passaram)" >> "$OUT"
else
  rc=$?
  echo "verify: exit $rc (ver verify.json)" >> "$OUT"
fi

echo "Evidência gravada em $DIR/"
echo "  - $OUT"
for svc in "${SERVICES[@]}"; do
  echo "  - $DIR/logs_${svc}.txt"
done
echo "  - $DIR/verify.json"
echo ""
echo "Agora preencha manualmente $DIR/$EXP.json com hipotese, observacao e conclusao."
