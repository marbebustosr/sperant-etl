"""Canal de entrada y fuente de cada comprador, desde la API de Sperant (03-dic-2026).

TunApp arma la lámina «Origen de lo que se vendió»: si el comprador no llegó por un anuncio u otro
toque digital, usa el canal de entrada y la fuente que la asesora registró en Sperant
(/v3/clients/{id}/projects → input_channel_name, source_name). Esto lo guarda en
sperant_canal_entrada. Corre después del ETL; si falla no tumba la carga principal.
"""
import os
import sys

import requests

SB = os.environ["SUPABASE_URL"].rstrip("/")
KEY = os.environ["SUPABASE_KEY"]
TOK = os.environ.get("SPERANT_API_TOKEN")
H = {"apikey": KEY, "Authorization": f"Bearer {KEY}", "Content-Type": "application/json"}


def main() -> int:
    if not TOK:
        print("SPERANT_API_TOKEN no configurado: se omite el canal de entrada")
        return 0
    r = requests.post(f"{SB}/rest/v1/rpc/compradores_ids", headers=H, json={}, timeout=60)
    if not r.ok:
        print(f"compradores_ids → {r.status_code}: {r.text[:400]}")
    r.raise_for_status()
    ids = [x["sperant_cliente_id"] for x in r.json()]
    filas, errores = [], 0
    for cid in ids:
        try:
            resp = requests.get(f"https://api.sperant.com/v3/clients/{cid}/projects",
                                headers={"Authorization": TOK}, timeout=20)
            resp.raise_for_status()
            for p in resp.json().get("data", []):
                a = p["attributes"]
                filas.append({"sperant_cliente_id": cid, "project_code": (a.get("code") or "").strip(),
                              "input_channel": (a.get("input_channel_name") or None),
                              "source": (a.get("source_name") or None)})
        except Exception as e:  # un cliente que falla no corta el resto
            errores += 1
            print(f"  cliente {cid}: {e}")
    if filas:
        w = requests.post(f"{SB}/rest/v1/sperant_canal_entrada?on_conflict=sperant_cliente_id,project_code",
                          headers={**H, "Prefer": "resolution=merge-duplicates"}, json=filas, timeout=60)
        w.raise_for_status()
    print(f"canal de entrada: {len(ids)} compradores, {len(filas)} filas, {errores} errores")
    return 0


if __name__ == "__main__":
    sys.exit(main())
