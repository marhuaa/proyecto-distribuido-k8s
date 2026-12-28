import os
import sys
import time
import json

# Permitir importar desde la carpeta raíz
sys.path.append(os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
from common.processor import generate_soap_xml, process_soap_xml

TOTAL_DOCS = int(os.getenv("TOTAL_DOCS", "20000"))
HASH_ITERATIONS = int(os.getenv("HASH_ITERATIONS", "200"))

def main():
    print(f"[SECUENCIAL] Iniciando procesamiento de {TOTAL_DOCS} comprobantes XML/SOAP...")
    start = time.perf_counter()

    count = 0
    total_pen_cents = 0
    total_usd_cents = 0
    total_igv_cents = 0
    xor_checksum = 0

    for doc_id in range(1, TOTAL_DOCS + 1):
        xml_data = generate_soap_xml(doc_id)
        res = process_soap_xml(xml_data, hash_iterations=HASH_ITERATIONS)

        count += 1
        total_igv_cents += res["igv_cents"]
        if res["currency"] == "PEN":
            total_pen_cents += res["total_cents"]
        else:
            total_usd_cents += res["total_cents"]
        xor_checksum ^= res["checksum"]

    elapsed = time.perf_counter() - start
    throughput = count / elapsed

    summary = {
        "mode": "sequential",
        "total_docs": count,
        "total_pen": total_pen_cents / 100.0,
        "total_usd": total_usd_cents / 100.0,
        "total_igv": total_igv_cents / 100.0,
        "xor_checksum": hex(xor_checksum),
        "elapsed_seconds": round(elapsed, 4),
        "throughput_docs_per_sec": round(throughput, 2),
    }

    print("\n=== RESULTADO SECUENCIAL DE REFERENCIA ===")
    print(json.dumps(summary, indent=2))

if __name__ == "__main__":
    main()