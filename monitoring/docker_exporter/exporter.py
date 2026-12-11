"""Micro-exporteur Prometheus léger pour le CPU et la RAM des conteneurs CryptoSentinel (`cs-*`).

Alternative multi-arch (Apple Silicon ARM64 + AMD64) légère à cAdvisor :
- Monte `/var/run/docker.sock` en lecture seule (`:ro`).
- Expose sur `:9108/metrics` les métriques `cs_container_cpu_percent`, `cs_container_memory_usage_bytes`,
  `cs_container_memory_limit_bytes`, `cs_container_memory_percent` et `cs_container_up`.
"""
import concurrent.futures
import os
import time

import docker
from prometheus_client import Gauge, start_http_server

PORT = int(os.getenv("EXPORTER_PORT", "9108"))
POLL_INTERVAL = float(os.getenv("POLL_INTERVAL_SEC", "10"))
PREFIX = os.getenv("CONTAINER_PREFIX", "cs-")

G_CPU = Gauge("cs_container_cpu_percent", "Utilisation CPU du conteneur (%)", ["container"])
G_MEM_BYTES = Gauge("cs_container_memory_usage_bytes", "Mémoire utilisée par le conteneur (octets)", ["container"])
G_MEM_LIMIT = Gauge("cs_container_memory_limit_bytes", "Limite mémoire du conteneur (octets)", ["container"])
G_MEM_PCT = Gauge("cs_container_memory_percent", "Pourcentage de la limite mémoire utilisée (%)", ["container"])
G_UP = Gauge("cs_container_up", "Statut de fonctionnement du conteneur (1=running)", ["container"])


def _compute_stats(container):
    """Récupère les statistiques instantanées d'un conteneur Docker."""
    name = container.name
    try:
        stats = container.stats(stream=False)
        cpu_stats = stats.get("cpu_stats") or {}
        precpu_stats = stats.get("precpu_stats") or {}
        cpu_delta = (cpu_stats.get("cpu_usage") or {}).get("total_usage", 0) - (
            (precpu_stats.get("cpu_usage") or {}).get("total_usage", 0)
        )
        sys_delta = cpu_stats.get("system_cpu_usage", 0) - precpu_stats.get("system_cpu_usage", 0)
        online_cpus = cpu_stats.get("online_cpus") or len((cpu_stats.get("cpu_usage") or {}).get("percpu_usage") or [1])
        cpu_pct = (cpu_delta / sys_delta) * online_cpus * 100.0 if sys_delta > 0 and cpu_delta > 0 else 0.0

        mem_stats = stats.get("memory_stats") or {}
        mem_usage = float(mem_stats.get("usage", 0))
        inactive_file = float((mem_stats.get("stats") or {}).get("inactive_file", 0))
        mem_working = max(mem_usage - inactive_file, 0.0)
        mem_limit = float(mem_stats.get("limit", 0))
        mem_pct = (mem_working / mem_limit * 100.0) if mem_limit > 0 else 0.0
        return name, cpu_pct, mem_working, mem_limit, mem_pct
    except Exception:
        return name, 0.0, 0.0, 0.0, 0.0


def main():
    client = docker.from_env()
    start_http_server(PORT)
    print("[DOCKER-EXPORTER] Démarré sur :%d/metrics (préfixe=%s, intervalle=%ss)" % (PORT, PREFIX, POLL_INTERVAL), flush=True)
    known = set()

    while True:
        try:
            containers = [c for c in client.containers.list() if c.name.startswith(PREFIX)]
            active_names = {c.name for c in containers}
            for gone in known - active_names:
                G_UP.labels(container=gone).set(0)
                G_CPU.labels(container=gone).set(0)
                G_MEM_BYTES.labels(container=gone).set(0)
                G_MEM_PCT.labels(container=gone).set(0)

            with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool:
                for name, cpu_pct, mem_w, mem_lim, mem_pct in pool.map(_compute_stats, containers):
                    G_UP.labels(container=name).set(1)
                    G_CPU.labels(container=name).set(round(cpu_pct, 2))
                    G_MEM_BYTES.labels(container=name).set(mem_w)
                    G_MEM_LIMIT.labels(container=name).set(mem_lim)
                    G_MEM_PCT.labels(container=name).set(round(mem_pct, 2))

            known |= active_names
        except Exception as exc:
            print("[DOCKER-EXPORTER] Erreur collecte : %s" % exc, flush=True)
        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
