# Parte E — Experimentos de Resiliência (runbook)

**Objetivo:** executar os quatro experimentos E1–E4 do enunciado (secção "Part E – Resilience experiments") e guardar as provas em `evidence/`.

Cada experimento segue o protocolo do enunciado:
> **hipótese → estado estável → perturbação → observação → conclusão**

Escreva a **hipótese antes de correr** a perturbação. Para cada experimento guarde em `evidence/E<id>/`:
- `commands.txt` — comandos executados (e ordem);
- `logs_<serviço>.txt` — saídas de `docker compose logs` dos serviços relevantes;
- `verify.json` — saída de `verify --seed 2026 --json`;
- `E<id>.json` — resumo do experimento (hipótese, observação, conclusão).

Um script auxiliar está em `scripts/evidence/capture_evidence.sh` e automatiza a recolha acima.

---

## Pré-requisitos (comum a E1–E4)

Corra uma vez, antes de qualquer experimento:

```bash
# 0. Token (obrigatório, uma única vez por máquina limpa)
python scripts/make_token.py          # cria token.env e secrets/admin-token.json (não comitar)

# 1. Levantar a stack do zero
docker compose down -v                # apenas se já existir uma stack anterior
docker compose up -d --build

# 2. Confirmar que todos os serviços estão up
docker compose ps
```

Todos os comandos abaixo devem ser corridos a partir da pasta `student/`. Se estiver no Windows PowerShell, use o Git Bash ou WSL (os ficheiros `.sh` devem ter finais de linha LF).

---

## E1 — Matar o scoring-engine a meio do heat, depois reiniciar

### Hipótese (escrever ANTES de correr)
A entrega é at-least-once com estado idempotente: matar o motor a meio do heat não faz perder leituras nem contar duplicados, porque (a) o commit de offset só acontece depois de `producer.flush()` (saída durável), (b) o leaderboard é um merge idempotente sobre `(ride_id, rev)`, e (c) janelas fechadas lembram a máscara de slots, pelo menos replay de um mesmo lote não é recontado.

### Estado estável (antes da perturbação)
```bash
# Levantar a stack (se ainda não estiver)
docker compose up -d --build

# Confirmar serviços
docker compose ps

# Iniciar o heat de referência (10 min, speedup 4)
docker compose --profile run run --rm simulator --heat-minutes 10 --speedup 4
```
Durante o heat, deixe correr até aproximadamente o meio (≈5 min de heat → com `speedup 4` são cerca de 75 s reais).

### Perturbação
```bash
# Aproximadamente a meio do heat:
docker compose kill scoring-engine

# O heat continua a correr no simulador até ao fim. Quando terminar, reinicie o motor:
docker compose start scoring-engine
```
Nota: `restart: unless-stopped` não reinicia automaticamente após um `kill`; é preciso o `docker compose start scoring-engine` explícito.

### Observação (o que registar)
```bash
# Logs do motor (procure "restored N closed windows", reprocessamento e sem erros de commit)
docker compose logs --tail=300 scoring-engine > evidence/E1/logs_scoring-engine.txt

# Logs do kafka (opcional, para confirmar offsets/consumer group)
docker compose logs --tail=100 kafka > evidence/E1/logs_kafka.txt

# Verificação após o heat
docker compose --profile tools run --rm verify --seed 2026 --json > evidence/E1/verify.json
```
O que procurar nos logs do `scoring-engine`:
- Após o `start`, o motor faz `load_closed_windows` (restaura janelas fechadas do tópico compactado `nazare.metrics.window`) e retoma do último offset commitado.
- Não deve haver `produce failed` nem erros de commit.

O que esperar do `verify`:
- K1–K4 (duros): **PASS**
- I1–I3 (duros): **PASS**
- A1–A3 (suaves): warn/pass

### Conclusão (template — preencher após a observação)
- Qual input foi replayado? (do último offset commitado até ao fim do log de telemetria)
- Por que não houve leitura contada duas vezes? (máscara de slots em janelas fechadas + leaderboard idempotente)
- Hipótese confirmada ou refutada?

### Ficheiro de evidência
`evidence/E1/E1.json` com: hipótese, comandos, excerto dos logs, saída do verify, conclusão.

---

## E2 — Parar o influxdb3-core durante ~60 s, depois reatar

### Hipótese (escrever ANTES de correr)
Parar o InfluxDB por cerca de 60 s durante um heat não causa perda de dados no InfluxDB (I1–I3 passam). Enquanto o InfluxDB estiver abaixo, o Telegraf bufferiza as métricas em memória (`metric_buffer_limit = 50000`, `flush_interval = 2s`) e tenta entregar novamente quando o serviço voltar; os ACKs de Kafka do scoring-engine não são afetados porque o motor escreve no Kafka, não no InfluxDB.

### Estado estável (antes da perturbação)
```bash
docker compose up -d --build
docker compose ps

# Iniciar o heat
docker compose --profile run run --rm simulator --heat-minutes 10 --speedup 4
```

### Perturbação
```bash
# Durante o heat (escolha um momento a meio):
docker compose stop influxdb3-core

# Aguardar cerca de 60 s (o heat continua a produzir para o Kafka)

# Reatar
docker compose start influxdb3-core
```

### Observação (o que registar)
```bash
# Logs do telegraf-ingest (procure erros de conexão ao InfluxDB e recuperação posterior)
docker compose logs --tail=300 telegraf-ingest > evidence/E2/logs_telegraf-ingest.txt

# Logs do influxdb3-core
docker compose logs --tail=100 influxdb3-core > evidence/E2/logs_influxdb3-core.txt

# Verificação (com InfluxDB, para checar I1–I3)
docker compose --profile tools run --rm verify --seed 2026 --json > evidence/E2/verify.json
```
O que procurar nos logs do `telegraf-ingest`:
- Mensagens de erro/timeout a escrever em `influxdb3-core` durante os ~60 s de paragem.
- Após o `start`, entregas bem-sucedidas (os pontos bufferizados são enviados).

O que esperar do `verify`:
- I1 (`telemetry_rows == unique`), I2 (conservação), I3 (leaderboard): **PASS** — sem perda de dados.
- K1–K4: **PASS** (o Kafka não foi afetado).

### Conclusão (template)
- O que o Telegraf fez com as métricas durante a paragem? (bufferizou e entregou após a recuperação)
- O que aconteceu aos ACKs de Kafka? (não afetados; o scoring-engine escreve no Kafka independentemente do InfluxDB)
- Hipótese confirmada ou refutada?

### Ficheiro de evidência
`evidence/E2/E2.json`.

---

## E3 — Reset do grupo de consumidores para o início e replay completo

### Hipótese (escrever ANTES de correr)
Repor os consumos do grupo `scoring-engine` para o início de `nazare.athlete.telemetry` e reiniciar o motor produz o mesmo resultado final, porque o estado é idempotente e as janelas fechadas lembram a máscara de slots (um replay de um lote já processado é detetado como `dup` ou `late`, nunca recontado).

### Perturbação (do enunciado; o grupo deve estar inativo)
```bash
# Parar o motor (grupo inativo — necessário para reset de offsets)
docker compose stop scoring-engine

# Reset dos offsets para o início do tópico de telemetria
docker compose exec kafka kafka-consumer-groups.sh \
  --bootstrap-server kafka:9092 \
  --group scoring-engine \
  --topic nazare.athlete.telemetry \
  --reset-offsets --to-earliest --execute

# Reiniciar o motor (reprocessa desde o início)
docker compose start scoring-engine
```

### Estado estável (antes da perturbação)
O heat de referência (seed 2026) deve já ter corrido pelo menos uma vez com sucesso (verify passou). Anote o resultado de referência (output do verify anterior).

### Observação (o que registar)
```bash
# Aguardar o motor reprocessar e reconvergir (ver logs até a saída "stats" estabilizar)
docker compose logs --tail=300 scoring-engine > evidence/E3/logs_scoring-engine.txt

# Verificação após o replay completo
docker compose --profile tools run --rm verify --seed 2026 --json > evidence/E3/verify.json
```
O que procurar nos logs:
- `restored N closed windows from nazare.metrics.window` no arranque.
- Reprocessamento de offsets antigos de telemetria sem `produce failed`.

O que esperar do `verify`:
- Mesmo resultado do baseline: K1–K4 e I1–I3 **PASS**.

### Conclusão (template)
- O resultado após o replay completo é igual ao antes? (compare verify.json com o baseline)
- Hipótese confirmada ou refutada?

### Ficheiro de evidência
`evidence/E3/E3.json`.

---

## E4 — Experimento de escolha própria

### Sugestão concreta (pode adaptar)
**Parar o Kafka brevemente durante o heat** (~30 s) e verificar que o scoring-engine se reconecta e não perde dados.

### Hipótese (escrever ANTES de correr)
O scoring-engine reconecta ao Kafka após uma paragem curta do broker e não perde mensagens, porque o consumer faz retry automático (`connect()` com `time.sleep(5)`) e o broker retém as mensagens até ao commit do offset.

### Estado estável
```bash
docker compose up -d --build
docker compose --profile run run --rm simulator --heat-minutes 10 --speedup 4
```

### Perturbação (exemplo)
```bash
docker compose stop kafka
# aguardar ~30 s
docker compose start kafka
```

### Observação
```bash
docker compose logs --tail=300 scoring-engine > evidence/E4/logs_scoring-engine.txt
docker compose logs --tail=100 kafka > evidence/E4/logs_kafka.txt
docker compose --profile tools run --rm verify --seed 2026 --json > evidence/E4/verify.json
```

### Conclusão (template)
- Hipótese (que poderia estar errada) e porquê.
- O que os logs mostram (reconexão, perda ou não de mensagens).
- Resultado do verify.
- Hipótese confirmada ou refutada?

### Ficheiro de evidência
`evidence/E4/E4.json`.

---

## Script auxiliar de captura

`scripts/evidence/capture_evidence.sh` automatiza a recolha acima. Uso:

```bash
# Captura para o E1 (serviços padrão: scoring-engine, kafka)
bash scripts/evidence/capture_evidence.sh E1

# Captura para o E2 (serviços específicos)
bash scripts/evidence/capture_evidence.sh E2 telegraf-ingest influxdb3-core

# Captura para o E3
bash scripts/evidence/capture_evidence.sh E3 scoring-engine kafka

# Captura para o E4
bash scripts/evidence/capture_evidence.sh E4 scoring-engine kafka
```

O script cria `evidence/E<id>/commands.txt`, `evidence/E<id>/logs_<serviço>.txt` e `evidence/E<id>/verify.json`. Depois, preencha manualmente `evidence/E<id>/E<id>.json` com a hipótese, observação e conclusão.

---

## Índice de evidências (para o relatório)

| Experimento | Ficheiro | Hipótese | Resultado |
|-------------|----------|----------|-----------|
| E1 | `evidence/E1/E1.json` | replay após crash não perde nem reconta leituras | K1–K4/I1–I3 passaram; 40 janelas restauradas e replay classificado como duplicado |
| E2 | `evidence/E2/E2.json` | indisponibilidade de InfluxDB por 60 s não perde métricas observáveis | K1–K4/I1–I3 passaram; Telegraf registou falhas de flush durante a paragem |
| E3 | `evidence/E3/E3.json` | replay integral desde earliest equivale ao baseline | checks duros do baseline e replay iguais; reset confirmou offset 0 nas quatro partições |
| E4 | `evidence/E4/E4.json` | paragem de Kafka por 30 s não altera o resultado | K1–K4/I1–I3 passaram; logs mostram falhas transitórias de ligação/DNS |

As provas E1–E4 foram executadas antes da consolidação final do dashboard; por isso os respetivos JSON registam cinco painéis. A prova clean-start final guarda a configuração entregue (quatro painéis) e voltou a passar A1–A3 e G1.
