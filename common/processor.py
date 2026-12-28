import hashlib
import random
import xml.etree.ElementTree as ET

def generate_soap_xml(doc_id: int, seed_base: int = 42) -> str:
    """Genera un comprobante XML/SOAP determinista a partir del doc_id."""
    rng = random.Random(seed_base + doc_id)
    ruc = f"20{rng.randint(100000000, 999999999)}"
    # Subtotal en centavos (entre S/ 10.00 y S/ 5,000.00)
    subtotal_cents = rng.randint(1000, 500000)
    currency = "PEN" if doc_id % 3 != 0 else "USD"

    return (
        '<?xml version="1.0" encoding="UTF-8"?>'
        '<soap:Envelope xmlns:soap="http://schemas.xmlsoap.org/soap/envelope/">'
        '  <soap:Body>'
        '    <Comprobante>'
        f'      <Id>{doc_id}</Id>'
        f'      <RUC>{ruc}</RUC>'
        f'      <Moneda>{currency}</Moneda>'
        f'      <SubtotalCentavos>{subtotal_cents}</SubtotalCentavos>'
        '    </Comprobante>'
        '  </soap:Body>'
        '</soap:Envelope>'
    )

def process_soap_xml(xml_str: str, hash_iterations: int = 200) -> dict:
    """Parsea el XML/SOAP, calcula impuestos y valida firma criptográfica."""
    root = ET.fromstring(xml_str)
    comp = root.find(".//Comprobante")

    doc_id = int(comp.find("Id").text)
    ruc = comp.find("RUC").text
    currency = comp.find("Moneda").text
    subtotal_cents = int(comp.find("SubtotalCentavos").text)

    # Cálculo exacto de IGV (18%) en centavos enteros
    igv_cents = (subtotal_cents * 18) // 100
    total_cents = subtotal_cents + igv_cents

    # Simulación de firma/validación criptográfica (carga CPU)
    digest = f"{doc_id}:{ruc}:{currency}:{total_cents}".encode("utf-8")
    for _ in range(hash_iterations):
        digest = hashlib.sha256(digest).digest()

    # Usamos los primeros 8 bytes del hash como entero para reducción XOR determinista
    checksum = int.from_bytes(digest[:8], byteorder="big")

    return {
        "doc_id": doc_id,
        "currency": currency,
        "subtotal_cents": subtotal_cents,
        "igv_cents": igv_cents,
        "total_cents": total_cents,
        "checksum": checksum,
    }