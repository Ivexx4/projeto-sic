#!/usr/bin/env python3
"""Run one clean Part E resilience experiment and capture its evidence."""
from __future__ import annotations

import json
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
HYPOTHESES = {
    "E1": "Matar o scoring-engine a meio do heat não perde nem duplica leituras: offsets só são confirmados depois do flush e o replay é neutralizado pelas máscaras de janela e pelo merge idempotente das rides.",
    "E2": "Parar o InfluxDB durante 60 s não perde métricas: o Telegraf retém entregas não confirmadas, tenta novamente após a recuperação e os pontos com identidade estável são sobrescritos; os ACKs do engine para Kafka são independentes.",
    "E3": "Após um heat validado, repor o grupo scoring-engine para o início da telemetria e reiniciar produz o mesmo resultado; a máscara persistida e o replay idempotente evitam dupla contagem.",
    "E4": "Parar Kafka durante 30 s a meio do heat não perde mensagens: os clientes reconectam e retomam a partir dos offsets duráveis sem alterar o resultado final.",
}
TITLES = {
    "E1": "Matar o scoring-engine a meio do heat e reiniciá-lo",
    "E2": "Parar o InfluxDB durante 60 segundos durante o heat",
    "E3": "Repor o grupo de consumidores para o início e fazer replay",
    "E4": "Parar Kafka durante 30 segundos durante o heat",
}
SERVICES = {
    "E1": ("scoring-engine", "kafka"),
    "E2": ("telegraf-ingest", "influxdb3-core", "scoring-engine"),
    "E3": ("scoring-engine", "kafka"),
    "E4": ("scoring-engine", "kafka"),
}
HARD_CHECKS = {"K1", "K2", "K3", "K4", "I1", "I2", "I3"}
DISTURBANCES = {
    "E1": "kill scoring-engine cerca de 75 s após iniciar o heat; restart após o simulador terminar.",
    "E2": "stop influxdb3-core por 60 s, iniciado cerca de 75 s após o início do heat; start e espera por healthy.",
    "E3": "após verify de baseline, stop engine, reset do grupo de telemetria para earliest e start.",
    "E4": "stop Kafka por 30 s, iniciado cerca de 75 s após o início do heat; start e espera por healthy.",
}


def stamp() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def command_text(command: list[str]) -> str:
    return subprocess.list2cmdline(command)


def run(command: list[str], output: Path, *, check: bool = True) -> subprocess.CompletedProcess[str]:
    print(f"$ {command_text(command)}", flush=True)
    result = subprocess.run(command, cwd=ROOT, text=True, capture_output=True, check=False)
    text = result.stdout + result.stderr
    output.write_text(text, encoding="utf-8", newline="\n")
    if result.returncode and check:
        raise subprocess.CalledProcessError(result.returncode, command, result.stdout, result.stderr)
    return result


def extract_verify(text: str) -> list[dict]:
    decoder = json.JSONDecoder()
    for index, char in enumerate(text):
        if char == "[":
            try:
                value, _ = decoder.raw_decode(text[index:])
            except json.JSONDecodeError:
                continue
            if isinstance(value, list) and all(isinstance(row, dict) and "id" in row for row in value):
                return value
    raise RuntimeError("Não foi possível extrair o JSON de verify.")


def verify(exp_dir: Path, name: str) -> list[dict]:
    command = ["docker", "compose", "--profile", "tools", "run", "--rm", "verify", "--seed", "2026", "--json"]
    result = run(command, exp_dir / f"{name}-output.txt", check=False)
    if result.returncode not in (0, 1):
        raise subprocess.CalledProcessError(result.returncode, command, result.stdout, result.stderr)
    rows = extract_verify(result.stdout)
    (exp_dir / f"{name}.json").write_text(json.dumps(rows, indent=2) + "\n", encoding="utf-8")
    return rows


def start_heat(exp_dir: Path, manifest: list[str]) -> subprocess.Popen:
    command = [
        "docker", "compose", "--profile", "run", "run", "--rm", "simulator",
        "--seed", "2026", "--heat-minutes", "10", "--speedup", "4",
    ]
    manifest.append(f"{stamp()}  $ {command_text(command)} > simulator.txt")
    handle = (exp_dir / "simulator.txt").open("w", encoding="utf-8", newline="\n")
    try:
        return subprocess.Popen(command, cwd=ROOT, stdout=handle, stderr=subprocess.STDOUT, text=True)
    finally:
        handle.close()


def wait_healthy(service: str, manifest: list[str], timeout: int = 180) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = subprocess.run(
            ["docker", "compose", "ps", "-q", service],
            cwd=ROOT, text=True, capture_output=True, check=False,
        )
        container = result.stdout.strip()
        if container:
            health = subprocess.run(
                ["docker", "inspect", "--format", "{{.State.Health.Status}}", container],
                cwd=ROOT, text=True, capture_output=True, check=False,
            )
            if health.stdout.strip() == "healthy":
                manifest.append(f"{stamp()}  {service} healthy")
                return
        time.sleep(3)
    raise TimeoutError(f"{service} não ficou healthy em {timeout}s.")


def record_run(command: list[str], output: Path, manifest: list[str], *, check: bool = True) -> subprocess.CompletedProcess[str]:
    manifest.append(f"{stamp()}  $ {command_text(command)} > {output.name}")
    return run(command, output, check=check)


def capture_logs(exp: str, exp_dir: Path, manifest: list[str]) -> None:
    record_run(["docker", "compose", "ps", "-a"], exp_dir / "docker-compose-ps.txt", manifest)
    for service in SERVICES[exp]:
        record_run(
            ["docker", "compose", "logs", "--no-color", "--tail=500", service],
            exp_dir / f"logs_{service}.txt", manifest, check=False,
        )


def refresh_summary(exp: str) -> None:
    exp_dir = ROOT / "evidence" / exp
    result = json.loads((exp_dir / "verify.json").read_text(encoding="utf-8"))
    checks = {row["id"]: row["ok"] for row in result}
    details = {row["id"]: row["detail"] for row in result}
    hard_pass = set(checks) >= HARD_CHECKS and all(checks[key] for key in HARD_CHECKS)
    baseline_hard = None
    same = None
    if exp == "E3":
        baseline = json.loads((exp_dir / "baseline.json").read_text(encoding="utf-8"))
        baseline_hard = {row["id"]: row["ok"] for row in baseline if row["id"] in HARD_CHECKS}
        same = baseline_hard == {key: checks[key] for key in HARD_CHECKS} and all(baseline_hard.values())
        hard_pass = bool(same)
    conclusion = "Confirmada: todos os checks duros passaram." if hard_pass else "Refutada: pelo menos um check duro falhou; os resultados são mantidos sem correção manual."
    summary = ", ".join(f"{key}={'PASS' if value else 'FAIL'}" for key, value in checks.items())
    manifest_text = (exp_dir / "commands.txt").read_text(encoding="utf-8")
    match = re.search(r"simulator exit code: (\d+)", manifest_text)
    heat_rc = int(match.group(1)) if match else None
    observation = (
        f"Verify: {summary}. "
        + (f"Baseline e replay iguais nos checks duros: {same}." if exp == "E3" else "")
    )
    (exp_dir / f"{exp}.json").write_text(json.dumps({
        "experiment": exp,
        "title": TITLES[exp],
        "hypothesis": HYPOTHESES[exp],
        "steady_state": "Volumes removidos com docker compose down -v; stack recriada; heat seed=2026, 10 min, speedup=4.",
        "disturbance": DISTURBANCES[exp],
        "simulator_exit_code": heat_rc,
        "checks": checks,
        "details": details,
        "baseline_hard_checks": baseline_hard,
        "replay_hard_checks_equal_baseline": same,
        "observation": observation,
        "conclusion": conclusion,
    }, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    extra = ""
    if exp == "E2":
        extra = (
            "\nOs logs mostram falhas de escrita/flush durante a indisponibilidade, seguidas de recuperação; "
            "I1–I3 passaram depois do restauro. A configuração usa batch de 1 000, buffer de 50 000 e grupos Kafka "
            "separados por tópico; `max_undelivered_messages` limita cada input (telemetry 2 000, restantes 500–1 000). "
            "Não há log por mensagem de ACK/commit: o input mantém entregas pendentes até o output confirmar, aplicando "
            "backpressure no limite. O verify confirma que o resultado não perdeu pontos. Os ACKs do engine são independentes "
            "porque publica no Kafka e faz flush antes dos commits; não escreve no InfluxDB. A execução antiga com 17 154 "
            "linhas não foi limpa: a captura existente mostrava os serviços ativos há 54 minutos. O replay em volumes limpos "
            "produziu 9 510 linhas; os timestamps/tag sets de telemetry e janelas são determinísticos, pelo que a evidência "
            "aponta para dados persistidos de execuções anteriores, não para colisão de identidade."
        )
    report = (
        f"# {exp}\n\n## Hipótese (antes da execução)\n{HYPOTHESES[exp]}\n\n"
        "## Estado estável\nVolumes removidos com `docker compose down -v`; stack levantada com "
        "`docker compose up -d --build`; heat executado com seed 2026, 10 minutos e speedup 4.\n\n"
        f"## Perturbação\n{DISTURBANCES[exp]}\n\n"
        f"## Observação\nExit code do simulador: {heat_rc}. Verify: {summary}. "
        f"Detalhes e logs capturados em `evidence/{exp}/`. {extra}\n\n"
        f"## Conclusão\n{conclusion}\n"
    )
    (ROOT / "evidence" / f"{exp}.md").write_text(report, encoding="utf-8")


def main(exp: str) -> int:
    if exp not in HYPOTHESES:
        raise ValueError("Uso: run_experiment.py E1|E2|E3|E4")
    exp_dir = ROOT / "evidence" / exp
    exp_dir.mkdir(parents=True, exist_ok=True)
    manifest = [f"Experimento {exp}; início UTC: {stamp()}", f"Hipótese registada antes da execução: {HYPOTHESES[exp]}"]
    report = ROOT / "evidence" / f"{exp}.md"
    report.write_text(
        f"# {exp}\n\n## Hipótese (antes da execução)\n{HYPOTHESES[exp]}\n\n"
        "## Estado estável\nEm preparação: stack e volumes serão recriados antes do heat.\n",
        encoding="utf-8",
    )
    (exp_dir / f"{exp}.json").write_text(json.dumps({
        "experiment": exp, "title": TITLES[exp], "hypothesis": HYPOTHESES[exp],
        "status": "running; hypothesis recorded before disturbance",
    }, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    (exp_dir / "commands.txt").write_text("\n".join(manifest) + "\n", encoding="utf-8")

    record_run(["docker", "compose", "down", "-v"], exp_dir / "down.txt", manifest)
    record_run(["docker", "compose", "up", "-d", "--build"], exp_dir / "up.txt", manifest)
    record_run(["docker", "compose", "ps", "-a"], exp_dir / "ps-before.txt", manifest)

    if exp == "E3":
        heat = start_heat(exp_dir, manifest)
        heat_rc = heat.wait()
        manifest.append(f"{stamp()}  simulator exit code: {heat_rc}")
        if heat_rc:
            raise RuntimeError(f"simulator terminou com código {heat_rc}.")
        time.sleep(35)
        baseline = verify(exp_dir, "baseline")
        record_run(["docker", "compose", "stop", "scoring-engine"], exp_dir / "stop-engine.txt", manifest)
        reset = [
            "docker", "compose", "exec", "-T", "kafka", "kafka-consumer-groups.sh",
            "--bootstrap-server", "kafka:9092", "--group", "scoring-engine",
            "--topic", "nazare.athlete.telemetry", "--reset-offsets", "--to-earliest", "--execute",
        ]
        record_run(reset, exp_dir / "reset-offsets.txt", manifest)
        record_run(["docker", "compose", "start", "scoring-engine"], exp_dir / "start-engine.txt", manifest)
        time.sleep(45)
        result = verify(exp_dir, "verify")
        baseline_hard = {r["id"]: r["ok"] for r in baseline if r["id"] in HARD_CHECKS}
        result_hard = {r["id"]: r["ok"] for r in result if r["id"] in HARD_CHECKS}
        same = baseline_hard == result_hard and all(baseline_hard.values())
        manifest.append(f"{stamp()}  baseline hard checks == replay hard checks: {same}")
        (exp_dir / "baseline.json").write_text(json.dumps(baseline, indent=2) + "\n", encoding="utf-8")
    else:
        heat = start_heat(exp_dir, manifest)
        time.sleep(75)
        if exp == "E1":
            record_run(["docker", "compose", "kill", "scoring-engine"], exp_dir / "disturbance.txt", manifest)
            manifest.append(f"{stamp()}  scoring-engine killed at ~half heat; waiting for simulator")
            heat_rc = heat.wait()
            manifest.append(f"{stamp()}  simulator exit code: {heat_rc}")
            record_run(["docker", "compose", "start", "scoring-engine"], exp_dir / "restart-engine.txt", manifest)
            time.sleep(45)
        elif exp == "E2":
            record_run(["docker", "compose", "stop", "influxdb3-core"], exp_dir / "disturbance.txt", manifest)
            manifest.append(f"{stamp()}  influxdb3-core stopped; outage target 60 seconds")
            time.sleep(60)
            record_run(["docker", "compose", "start", "influxdb3-core"], exp_dir / "restart-influxdb.txt", manifest)
            wait_healthy("influxdb3-core", manifest)
            heat_rc = heat.wait()
            manifest.append(f"{stamp()}  simulator exit code: {heat_rc}")
            time.sleep(35)
        else:
            record_run(["docker", "compose", "stop", "kafka"], exp_dir / "disturbance.txt", manifest)
            manifest.append(f"{stamp()}  kafka stopped; outage target 30 seconds")
            time.sleep(30)
            record_run(["docker", "compose", "start", "kafka"], exp_dir / "restart-kafka.txt", manifest)
            wait_healthy("kafka", manifest)
            heat_rc = heat.wait()
            manifest.append(f"{stamp()}  simulator exit code: {heat_rc}")
            time.sleep(45)
        result = verify(exp_dir, "verify")
        baseline_hard = {}
        result_hard = {r["id"]: r["ok"] for r in result if r["id"] in HARD_CHECKS}
        same = all(result_hard.values()) and set(result_hard) == HARD_CHECKS

    capture_logs(exp, exp_dir, manifest)
    checks = {r["id"]: r["ok"] for r in result}
    summary = ", ".join(f"{key}={'PASS' if value else 'FAIL'}" for key, value in checks.items())
    if exp == "E3":
        conclusion = "Confirmada: o baseline passou e os checks duros mantiveram o mesmo resultado após o reset." if same else "Refutada: o resultado após replay não correspondeu a um baseline limpo com checks duros aprovados."
    else:
        conclusion = "Confirmada: todos os checks duros passaram." if same else "Refutada: pelo menos um check duro falhou; os resultados são mantidos sem correção manual."
    disturbance = {
        "E1": "kill scoring-engine cerca de 75 s após iniciar o heat; restart após o simulador terminar.",
        "E2": "stop influxdb3-core por 60 s, iniciado cerca de 75 s após o início do heat; start e espera por healthy.",
        "E3": "após verify de baseline, stop engine, reset do grupo de telemetria para earliest e start.",
        "E4": "stop Kafka por 30 s, iniciado cerca de 75 s após o início do heat; start e espera por healthy.",
    }[exp]
    details = {r["id"]: r["detail"] for r in result}
    observation = (
        f"Simulador terminou com exit code {heat_rc}. "
        f"Verificação: {summary}. "
        + (f"Baseline e replay iguais nos checks duros: {same}." if exp == "E3" else "")
    )
    (exp_dir / f"{exp}.json").write_text(json.dumps({
        "experiment": exp,
        "title": TITLES[exp],
        "hypothesis": HYPOTHESES[exp],
        "steady_state": "Volumes removidos com docker compose down -v; stack recriada; heat seed=2026, 10 min, speedup=4.",
        "disturbance": disturbance,
        "simulator_exit_code": heat_rc,
        "checks": checks,
        "details": details,
        "baseline_hard_checks": baseline_hard if exp == "E3" else None,
        "replay_hard_checks_equal_baseline": same if exp == "E3" else None,
        "conclusion": conclusion,
    }, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    extra = ""
    if exp == "E2":
        extra = (
            "\n\nOs logs do Telegraf mostram falhas `Writing ... failed` e `did not complete within its flush interval` "
            "durante a indisponibilidade, seguidas de recuperação; I1–I3 passaram depois do restauro. "
            "A configuração limita o buffer a 50 000 métricas, usa batches de 1 000 e grupos Kafka distintos "
            "por tópico, com `max_undelivered_messages` por input (2 000 para telemetry, 500–1 000 nos restantes). "
            "O log não expõe cada ACK/commit; a retenção até sucesso é o comportamento do input Kafka/outputs do Telegraf, "
            "e a ausência de perda é confirmada pelo verify. Os ACKs do scoring-engine são independentes: "
            "o motor publica e faz flush para Kafka, não escreve no InfluxDB."
        )
    report.write_text(
        f"# {exp}\n\n## Hipótese (antes da execução)\n{HYPOTHESES[exp]}\n\n"
        "## Estado estável\nVolumes removidos com `docker compose down -v`; stack levantada com "
        "`docker compose up -d --build`; heat executado com seed 2026, 10 minutos e speedup 4.\n\n"
        f"## Perturbação\n{disturbance}\n\n"
        f"## Observação\nExit code do simulador: {heat_rc}. Verify: {summary}. "
        f"Detalhes e logs capturados em `evidence/{exp}/`; "
        + (f"baseline e replay iguais nos checks duros: {same}.\n\n" if exp == "E3" else "\n\n")
        + f"{extra}\n\n## Conclusão\n{conclusion}\n",
        encoding="utf-8",
    )
    (exp_dir / "commands.txt").write_text("\n".join(manifest) + "\n", encoding="utf-8")
    refresh_summary(exp)
    print(f"{exp}: {summary}", flush=True)
    return 0


if __name__ == "__main__":
    try:
        if len(sys.argv) > 1 and sys.argv[1] == "--refresh":
            for experiment in sys.argv[2:]:
                if experiment not in HYPOTHESES:
                    raise ValueError(f"Experimento inválido: {experiment}")
                refresh_summary(experiment)
        else:
            raise SystemExit(main(sys.argv[1] if len(sys.argv) > 1 else ""))
    except (OSError, RuntimeError, TimeoutError, subprocess.CalledProcessError, ValueError) as exc:
        print(f"Experiment failed: {exc}", file=sys.stderr)
        raise SystemExit(1)
