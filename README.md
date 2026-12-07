# SIC PL — Plataforma de Telemetria em Tempo Real — Nazaré

Trabalho prático da disciplina Sistemas de Informação e Comunicação — Plataformas (PL), ano letivo 2026/2027. Instalação do IPLeiria.

## O que é

Uma plataforma de streaming que recebe telemetria de atletas de surf de grandes ondas (Praia do Norte, Nazaré), condições de uma boia de ondas e notas de juízes, produz um _leaderboard_ ao vivo, janelas de estatística por atleta, eventos atrasados e alarmes, e armazena tudo no InfluxDB 3 com dashboard no Grafana.

Stack: Kafka 4.0 (KRaft), InfluxDB 3 Core 3.12, Telegraf 1.40, Grafana 12.4.3, Python 3.11 + kafka-python 2.3.1.

## Pré-requisitos

- Docker Compose (v2) instalado e em execução
- Ligação à internet (necessária apenas para `alarms-init` baixar os plugins do Processing Engine do InfluxDB 3)
- Para executar localmente sem Docker: Python 3.11

## Passo 0 — Token do InfluxDB (obrigatório, uma única vez)

O token **não é enviado para o repositório** e é gerado em cada máquina:

Linux/macOS:
```bash
docker run --rm -v "$PWD:/work" -w /work python:3.12-slim python scripts/make_token.py
```

Windows PowerShell:
```powershell
docker run --rm -v "${PWD}:/work" -w /work python:3.12-slim python scripts/make_token.py
```

Isto cria `token.env` com `INFLUX3_TOKEN` e `INFLUXDB3_AUTH_TOKEN`. O ficheiro fica fora do controlo de versão (ver `.gitignore`).

## Passo 1 — Arranque da plataforma (comando único)

```bash
docker compose up -d --build
```

Isso levanta:

- `kafka`, `kafka-init` (tópicos)
- `influxdb3-core`, `influxdb3-init` (base de dados `nazare` e tabelas), `influxdb3-explorer`
- `alarms-init` (plugins e _triggers_ de alarme)
- `telegraf-ingest`, `telegraf-edge`
- `scoring-engine`
- `grafana` (fonte de dados + dashboard provisionados por ficheiro)
- `webhook` (destino dos alarmes)

Apenas os serviços `scoring-engine`, `simulator`, `verify`, `webhook` e `probe` são construídos localmente (imagem `nazare-<serviço>:1.0`).

## Passo 2 — Verificações (checkpoints)

### Checkpoint A — sonda de isolamento

```bash
docker compose --profile tools run --rm probe
```

Esperado: todas as linhas do relatório dizem `as_designed: true`. Guardar em `evidence/A_probe.json`.

### Checkpoint B — testes do motor de pontuação

Sem Docker:

```bash
cd scoring_engine
python -m unittest discover -s tests -v
```

ou em Windows PowerShell:

```powershell
py -m unittest discover -s tests -v
```

### Checkpoint C — run ponta-a-ponta

```bash
docker compose --profile run run --rm simulator --heat-minutes 10 --speedup 4
docker compose --profile tools run --rm verify --seed 2026
```

Esperado: K1–K4 e I1–I3 passam (checks duros). A1–A3 avisam (checks suaves).

### Checkpoint D — alarmes e _dashboard_

```bash
docker compose run --rm alarms-init
```

Provocar cada alarme com a semente pública e consultar `docker compose logs webhook`.

## Passo 3 — Prova de arranque a partir do zero (clean-start proof)

```bash
docker compose down -v
docker run --rm -v "$PWD:/work" -w /work python:3.12-slim python scripts/make_token.py
docker compose up -d --build
docker compose --profile run run --rm simulator --heat-minutes 10 --speedup 4
docker compose --profile tools run --rm verify --seed 2026
```

Os alarmes devem disparar e o _dashboard_ deve mostrar os quatro painéis com dados, sem qualquer outra ação manual. Guardar `docker compose ps -a` e capturas de ecrã em `evidence/`.

## Plataformas suportadas

| Plataforma           | Comando de arranque            | Notas                                                            |
| -------------------- | ------------------------------ | ---------------------------------------------------------------- |
| Linux                | `docker compose up -d --build` | Usar caminhos estilo Linux                                       |
| macOS                | `docker compose up -d --build` | Docker Desktop; montagem de volumes nativa                       |
| Windows (PowerShell) | `docker compose up -d --build` | Manter ficheiros `.sh` com finais de linha LF (`.gitattributes`) |

Em Windows, não usar finais de linha CRLF em scripts de shell: um `setup.sh` com CRLF falha dentro do _container_ com um erro enganoso.

## Entregáveis (ficheiro zip)

Conforme a secção 7 do enunciado, o zip `SIC_Nazare_<números de estudante>.zip` deve conter:

```
compose.yaml            telegraf/ingest.conf  telegraf/edge.conf
scoring_engine/         (core.py engine.py main.py Dockerfile requirements.txt tests/)
scripts/                (tudo o que foi alterado ou adicionado, incluindo scripts/setup/setup.sh)
grafana/provisioning/   (conforme fornecido, a menos que tenha sido alterado)
dashboard/nazare.json   dashboard/queries.sql
evidence/               (A_probe.json, E1…E4, prova de arranque a partir do zero, capturas, saídas do verify)
report.pdf
README.md
```

**Não incluir**: `token.env`, `secrets/admin-token.json`, ambientes virtuais ou `__pycache__`. Um entregável que contenha uma credencial perde a pontuação da decisão D13.

## Notas de execução

- `docker compose down -v` apaga todos os volumes, incluindo o token adotado pelo InfluxDB. Depois dele, criar sempre um novo token (Passo 0) antes de voltar a levantar a stack.
- Os _jobs_ de arranque (`kafka-init`, `influxdb3-init`, `alarms-init`) correm a cada `docker compose up`; devem ser idempotentes (não falhar se executados duas vezes).
- Só `alarms-init` precisa de internet (baixar os plugins do Processing Engine). O resto da plataforma arranca sem rede.
  Sem conectividade, `docker compose up` continua: registe `alarms-init` como não concluído e execute-o mais tarde com
  `docker compose up alarms-init` quando houver rede. Os alarmes e o webhook só ficam disponíveis depois desse job.
- O ficheiro `dashboard/nazare.json` é a fonte de verdade do _dashboard_; alterações feitas na interface do Grafana não são guardadas automaticamente. Exportar novamente antes de entregar.

## Registo de versões

Linux/macOS:
```bash
bash scripts/evidence/record_versions.sh
```

Windows PowerShell:
```powershell
bash scripts/evidence/record_versions.sh
```
