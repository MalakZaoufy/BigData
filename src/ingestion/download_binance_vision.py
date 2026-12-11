import io
import os
import zipfile
from datetime import datetime, timezone
import requests

SYMBOLS = [
    s.strip().upper()
    for s in os.getenv(
        "BINANCE_SYMBOLS",
        "BTCUSDT,ETHUSDT,SOLUSDT,XRPUSDT,DOGEUSDT,PEPEUSDT,SHIBUSDT",
    ).split(",")
    if s.strip()
]

OUTPUT_DIR = os.getenv("BINANCE_VISION_DIR", "/opt/spark-apps/data/raw/binance_vision")
BASE_URL = "https://data.binance.vision/data/spot/monthly/klines"


def find_latest_available_month() -> str:
    """Trouve automatiquement le dernier mois complet publié sur Binance Vision."""
    now = datetime.now(timezone.utc)
    candidates = []
    # Essayer les 3 mois précédents la date système + quelques mois récents sûrs en secours
    y, m = now.year, now.month
    for _ in range(4):
        m -= 1
        if m == 0:
            m = 12
            y -= 1
        candidates.append(f"{y:04d}-{m:02d}")
    for fallback in ["2025-10", "2025-09", "2025-06", "2024-12"]:
        if fallback not in candidates:
            candidates.append(fallback)

    for ym in candidates:
        test_url = f"{BASE_URL}/BTCUSDT/1m/BTCUSDT-1m-{ym}.zip"
        try:
            resp = requests.head(test_url, timeout=10)
            if resp.status_code == 200:
                print(f"[INFO] Mois historique détecté sur Binance Vision : {ym}")
                return ym
        except Exception:
            continue
    raise RuntimeError("Impossible de joindre data.binance.vision (vérifie ta connexion Internet).")


def download_month_for_all_symbols(year_month: str):
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    total_files = 0

    for symbol in SYMBOLS:
        sym_dir = os.path.join(OUTPUT_DIR, symbol)
        os.makedirs(sym_dir, exist_ok=True)
        csv_filename = f"{symbol}-1m-{year_month}.csv"
        csv_path = os.path.join(sym_dir, csv_filename)

        if os.path.exists(csv_path) and os.path.getsize(csv_path) > 0:
            print(f"  [SKIP] {csv_filename} déjà présent.")
            total_files += 1
            continue

        url = f"{BASE_URL}/{symbol}/1m/{symbol}-1m-{year_month}.zip"
        print(f"  [DOWNLOAD] {url} ...")
        resp = requests.get(url, timeout=60)
        if resp.status_code != 200:
            print(f"  [WARN] Non trouvé ({resp.status_code}) pour {symbol} ({year_month}), ignoré.")
            continue

        # Extraction directe depuis la RAM sans sauvegarder le .zip (économie disque !)
        with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
            zf.extractall(sym_dir)
        size_mb = os.path.getsize(csv_path) / (1024 * 1024)
        print(f"  [OK] {csv_filename} extrait ({size_mb:.2f} Mo)")
        total_files += 1

    print(f"[TERMINÉ] {total_files}/{len(SYMBOLS)} fichiers CSV historiques prêts dans {OUTPUT_DIR}")


if __name__ == "__main__":
    ym = os.getenv("BINANCE_MONTH") or find_latest_available_month()
    download_month_for_all_symbols(ym)