#!/usr/bin/env python3
"""
Docling Price Tables Extraction API Server

This script creates a Flask API server focused on extracting price tables
from PDF documents via Docling.
"""

import os
import json
import tempfile
import zipfile
import uuid
import re
from typing import List, Optional
from flask import Response
from flask import Flask, request, jsonify
import logging
from werkzeug.utils import secure_filename
from docling.document_converter import DocumentConverter

app = Flask(__name__)
logging.basicConfig(level=logging.DEBUG)
logger = logging.getLogger(__name__)
# Ensure Flask doesn't escape non-ASCII characters in JSON (e.g. "º", "ª")
app.config['JSON_AS_ASCII'] = False

# Configuration
UPLOAD_FOLDER = tempfile.gettempdir()
ALLOWED_EXTENSIONS = {'pdf', 'zip'}
app.config['UPLOAD_FOLDER'] = UPLOAD_FOLDER
app.config['MAX_CONTENT_LENGTH'] = 16 * 1024 * 1024  # 16MB max upload size


def allowed_file(filename):
    """Check if the file extension is allowed."""
    return '.' in filename and filename.rsplit('.', 1)[1].lower() in ALLOWED_EXTENSIONS


def json_response(payload, status=200):
    """Return a Response with UTF-8 JSON (no ASCII escaping)."""
    return Response(json.dumps(payload, ensure_ascii=False), status=status, mimetype='application/json')


def export_document_payload(document):
    """Export multiple representations from a Docling document safely."""
    exports = {}
    try:
        exports["text"] = document.export_to_text()
    except Exception:
        exports["text"] = None

    for method_name, export_key in [
        ("export_to_markdown", "markdown"),
        ("export_to_html", "html"),
    ]:
        exporter = getattr(document, method_name, None)
        if exporter:
            try:
                exports[export_key] = exporter()
            except Exception:
                exports[export_key] = None

    return exports


def _clean_numeric(value: str) -> Optional[float]:
    if not isinstance(value, str):
        return None
    cleaned = value.strip().replace('€', '').replace('|', '')
    if cleaned in {'', '-', '—'}:
        return None
    normalized = cleaned.replace('.', '').replace(',', '.')
    try:
        return float(normalized)
    except ValueError:
        return None


def _extract_decimal_values(text: str, max_count: int = 6) -> List[Optional[float]]:
    if not text:
        return []
    values = re.findall(r"\d{1,3}(?:\.\d{3})*,\d+", text)
    parsed = [_clean_numeric(v) for v in values]
    return parsed[:max_count]


def _has_any_value(values: List[Optional[float]]) -> bool:
    return any(v is not None for v in values)


def _normalize_tarifa(value: Optional[str], fallback: str) -> str:
    if not value:
        return fallback
    return value.strip().upper()


def _build_empty_result(company_name: str) -> dict:
    """Build empty result structure with the new producto-based schema."""
    return {
        'filename': company_name,
        'producto': []
    }


def _build_tarifa_entry(name: str, p1=None, p2=None, p3=None, p4=None, p5=None, p6=None) -> dict:
    """Build a tarifa entry with p1-p6 values."""
    return {
        'name': name,
        'p1': p1,
        'p2': p2,
        'p3': p3,
        'p4': p4,
        'p5': p5,
        'p6': p6
    }


def _build_producto_entry(name: str, potencia_tarifas: list, energia_tarifas: list, extras: dict = None) -> dict:
    """Build a producto entry with preciosPotencia and preciosEnergia."""
    entry = {
        'name': name,
        'preciosPotencia': {
            'tarifa': potencia_tarifas
        },
        'preciosEnergia': {
            'tarifa': energia_tarifas
        }
    }
    if extras:
        entry.update(extras)
    return entry


def _find_line_matching(text: str, pattern: str) -> Optional[str]:
    if not text:
        return None
    regex = re.compile(pattern, re.IGNORECASE)
    for line in text.splitlines():
        if regex.search(line):
            return line.strip()
    return None


def parse_adx_from_text(text: str) -> dict:
    """Parse ADX format electricity price tables.
    
    ADX tables have multiple products (BRIEL CHEFF1, BRIEL CHEFF2, etc.)
    Each product has tariffs (2.0TD, 3.0TD, 6.1TD) with P1-P6 values
    for both Potencia (€/kWdía) and Energía (€/kWh).
    
    Table structure (16+ columns):
    | Producto | TARIFA | P1 | P2 | P3 | P4 | P5 | P6 | P1 | P2 | P3 | P4 | P5 | P6 | MARGEN_POT | MARGEN_ENE |
    """
    result = _build_empty_result('ADX')
    if not text:
        return result

    tarifa_pattern = re.compile(r"^\d\.\d\s*TD$", re.IGNORECASE)
    products_map = {}

    for line in text.splitlines():
        if '|' not in line:
            continue
        if line.strip().startswith('|-'):
            continue
        
        parts = [p.strip() for p in line.split('|')]
        if len(parts) < 10:
            continue
        
        tarifa_idx = None
        for i, part in enumerate(parts):
            if tarifa_pattern.match(part):
                tarifa_idx = i
                break
        
        if tarifa_idx is None:
            continue
        
        product = parts[tarifa_idx - 1] if tarifa_idx > 0 else ''
        if not product or product.upper() in ('TARIFA', 'PRODUCTO', 'P1', 'P2', 'P3', 'P4', 'P5', 'P6'):
            continue
        
        tarifa = _normalize_tarifa(parts[tarifa_idx], '2.0TD')
        
        value_parts = parts[tarifa_idx + 1:]
        values = [_clean_numeric(p) if p else None for p in value_parts]
        
        values = values + [None] * (12 - len(values))
        potencia = values[:6]
        energia = values[6:12]

        if not _has_any_value(potencia) and not _has_any_value(energia):
            continue

        if any(v is not None and v > 1.5 for v in potencia + energia):
            continue

        product_entry = products_map.setdefault(product, {})
        if tarifa in product_entry:
            continue

        product_entry[tarifa] = {
            'potencia': potencia,
            'energia': energia,
        }

    if not products_map:
        return result

    productos = []
    for product_name, tarifas_map in products_map.items():
        potencia_tarifas = []
        energia_tarifas = []
        
        for tarifa_name, values in tarifas_map.items():
            pot = values['potencia']
            potencia_tarifas.append(_build_tarifa_entry(
                tarifa_name,
                p1=pot[0] if len(pot) > 0 else None,
                p2=pot[1] if len(pot) > 1 else None,
                p3=pot[2] if len(pot) > 2 else None,
                p4=pot[3] if len(pot) > 3 else None,
                p5=pot[4] if len(pot) > 4 else None,
                p6=pot[5] if len(pot) > 5 else None
            ))
            
            ene = values['energia']
            energia_tarifas.append(_build_tarifa_entry(
                tarifa_name,
                p1=ene[0] if len(ene) > 0 else None,
                p2=ene[1] if len(ene) > 1 else None,
                p3=ene[2] if len(ene) > 2 else None,
                p4=ene[3] if len(ene) > 3 else None,
                p5=ene[4] if len(ene) > 4 else None,
                p6=ene[5] if len(ene) > 5 else None
            ))
        
        productos.append(_build_producto_entry(product_name, potencia_tarifas, energia_tarifas))

    result['producto'] = productos
    return result


def _extract_numbers_after_label(text: str, label: str, max_count: int = 6) -> List[Optional[float]]:
    if not text:
        return []
    lines = text.splitlines()
    start_idx = next((i for i, line in enumerate(lines) if label.lower() in line.lower()), None)
    if start_idx is None:
        return []
    block = '\n'.join(lines[start_idx:start_idx + 20])
    values = re.findall(r"\d{1,3}(?:\.\d{3})*,\d+|\d+", block)
    parsed = [_clean_numeric(v) for v in values]
    return parsed[:max_count]


def _extract_block_after_label(text: str, label: str, max_lines: int = 20) -> str:
    if not text:
        return ''
    lines = text.splitlines()
    start_idx = next((i for i, line in enumerate(lines) if label.lower() in line.lower()), None)
    if start_idx is None:
        return ''
    return '\n'.join(lines[start_idx:start_idx + max_lines])


def _find_year_in_text(text: str) -> Optional[int]:
    if not text:
        return None
    match = re.search(r"\b(20\d{2})\b", text)
    if not match:
        return None
    return int(match.group(1))


def _days_in_year(year: Optional[int]) -> int:
    if not year:
        return 365
    is_leap = year % 4 == 0 and (year % 100 != 0 or year % 400 == 0)
    return 366 if is_leap else 365


def parse_gesternova_from_text(text: str) -> dict:
    """Parse Gesternova format electricity price tables.
    
    Gesternova has a single product with:
    - Precio Término Potencia (€/kW Año) - needs conversion to daily (÷365)
    - Precio Término Energía (cént.€/kWh) - needs conversion to euros (÷100)
    
    The format has labels first, then P1-P6 headers, then values appear later
    in the document after markers like 'Localidad' or 'Firmado'.
    """
    result = _build_empty_result('Gesternova')
    if not text:
        return result

    product_match = re.search(r"Producto\s+Contigo\s+Energía[:\s]*([^\n]+)", text, re.IGNORECASE)
    product_name = product_match.group(1).strip() if product_match else 'Gesternova'
    
    tarifa_match = re.search(r"\b(\d\.\dTD)\b", text, re.IGNORECASE)
    tarifa = _normalize_tarifa(tarifa_match.group(1) if tarifa_match else None, '2.0TD')

    all_decimal_values = re.findall(r"\d{1,3}(?:\.\d{3})*,\d+", text)
    parsed_values = [_clean_numeric(v) for v in all_decimal_values if _clean_numeric(v) is not None]
    
    potencia_vals = []
    energia_vals = []
    excedentes_val = None
    
    price_values = [v for v in parsed_values if v is not None and 1.0 < v < 100.0]
    
    if len(price_values) >= 3:
        potencia_vals = price_values[:2]
        remaining = price_values[2:]
        energia_candidates = [v for v in remaining if 10.0 < v < 50.0]
        if energia_candidates:
            energia_vals = energia_candidates[:3]
    elif len(price_values) == 2:
        potencia_vals = price_values[:2]
    
    excedentes_candidates = [v for v in parsed_values if v is not None and 0.01 < v < 0.2]
    if excedentes_candidates:
        excedentes_val = excedentes_candidates[0]

    annual_potencia = bool(re.search(r"€/kW\s*Año|kW\s*Año", text, re.IGNORECASE))
    if annual_potencia and potencia_vals:
        detected_year = _find_year_in_text(text)
        days_in_year = _days_in_year(detected_year)
        potencia_vals = [v / days_in_year if v is not None else None for v in potencia_vals]

    is_cents = bool(re.search(r"cént\.?€|c€/kWh", text, re.IGNORECASE))
    if is_cents and energia_vals:
        energia_vals = [v / 100 if v is not None else None for v in energia_vals]

    potencia = potencia_vals + [None] * (6 - len(potencia_vals))
    energia = energia_vals + [None] * (6 - len(energia_vals))

    extras = {}
    if excedentes_val is not None:
        extras['precioExcedentes'] = excedentes_val

    potencia_tarifa = _build_tarifa_entry(
        tarifa,
        p1=potencia[0] if len(potencia) > 0 else None,
        p2=potencia[1] if len(potencia) > 1 else None,
        p3=potencia[2] if len(potencia) > 2 else None,
        p4=potencia[3] if len(potencia) > 3 else None,
        p5=potencia[4] if len(potencia) > 4 else None,
        p6=potencia[5] if len(potencia) > 5 else None
    )
    energia_tarifa = _build_tarifa_entry(
        tarifa,
        p1=energia[0] if len(energia) > 0 else None,
        p2=energia[1] if len(energia) > 1 else None,
        p3=energia[2] if len(energia) > 2 else None,
        p4=energia[3] if len(energia) > 3 else None,
        p5=energia[4] if len(energia) > 4 else None,
        p6=energia[5] if len(energia) > 5 else None
    )

    result['producto'] = [_build_producto_entry(product_name, [potencia_tarifa], [energia_tarifa], extras)]
    return result


def parse_total_from_text(text: str) -> dict:
    """Parse Total/Eleia format electricity price tables.
    
    Total has tables with:
    - PRECIO POTENCIA (€/kWdía) with tariffs 2.0TD, 3.0TD, 6.1TD, 6.2TD
    - TÉRMINO DE ENERGÍA (c€/kWh) with PRECIO CLÁSICA TER/BASE tables
    Energy values are in c€/kWh (cents), need to convert to €/kWh.
    """
    result = _build_empty_result('Total')
    if not text:
        return result

    product_match = re.search(r"TDE\s*\d+|ELEIA", text, re.IGNORECASE)
    product_name = product_match.group(0).strip() if product_match else 'Total'

    data_rows = []
    for line in text.splitlines():
        if '|' not in line:
            continue
        if line.strip().startswith('|-'):
            continue
        parts = [p.strip() for p in line.split('|') if p.strip()]
        if len(parts) < 3:
            continue
        data_rows.append(parts)

    tarifa_pattern = re.compile(r"(\d\.\d)TD", re.IGNORECASE)
    potencia_map = {}
    energia_map = {}
    
    in_potencia_section = False
    in_energia_section = False
    
    for line in text.splitlines():
        line_lower = line.lower()
        if 'precio potencia' in line_lower or '€/kw/día' in line_lower or '€/kwdía' in line_lower or '€/kw y día' in line_lower:
            in_potencia_section = True
            in_energia_section = False
            continue
        if 'término de energía' in line_lower or '€/kwh' in line_lower or 'precio energía' in line_lower or 'precio clásica' in line_lower:
            in_potencia_section = False
            in_energia_section = True
            continue
        
        if '|' not in line:
            continue
        
        parts = [p.strip() for p in line.split('|') if p.strip()]
        if len(parts) < 3:
            continue
        
        tarifa_match = tarifa_pattern.search(parts[0])
        if not tarifa_match:
            continue
        
        tarifa = f"{tarifa_match.group(1)}TD".upper()
        values = [_clean_numeric(p) for p in parts[1:7]]
        values = values + [None] * (6 - len(values))
        
        if not _has_any_value(values):
            continue
        
        if in_potencia_section and tarifa not in potencia_map:
            potencia_map[tarifa] = values
        elif in_energia_section and tarifa not in energia_map:
            energia_map[tarifa] = values

    if not potencia_map and not energia_map:
        for row in data_rows:
            tarifa_match = tarifa_pattern.search(row[0])
            if not tarifa_match:
                continue
            tarifa = f"{tarifa_match.group(1)}TD".upper()
            values = [_clean_numeric(p) for p in row[1:]]
            
            if len(values) >= 12:
                pot_vals = values[:6]
                ene_vals = values[6:12]
                if tarifa not in potencia_map:
                    potencia_map[tarifa] = pot_vals
                if tarifa not in energia_map:
                    energia_map[tarifa] = ene_vals
            elif len(values) >= 6:
                all_small = all(v is None or v < 0.5 for v in values[:6])
                if all_small and tarifa not in potencia_map:
                    potencia_map[tarifa] = values[:6]
                elif tarifa not in energia_map:
                    energia_map[tarifa] = values[:6]

    all_tarifas = sorted(set(list(potencia_map.keys()) + list(energia_map.keys())))
    
    if not all_tarifas:
        return result

    potencia_tarifas = []
    energia_tarifas = []
    
    for tarifa in all_tarifas:
        pot = potencia_map.get(tarifa, [None] * 6)
        pot = pot + [None] * (6 - len(pot))
        potencia_tarifas.append(_build_tarifa_entry(
            tarifa,
            p1=pot[0], p2=pot[1], p3=pot[2],
            p4=pot[3], p5=pot[4], p6=pot[5]
        ))
        
        ene = energia_map.get(tarifa, [None] * 6)
        ene = ene + [None] * (6 - len(ene))
        is_cents = any(v is not None and v > 1 for v in ene)
        if is_cents:
            ene = [v / 100 if v is not None else None for v in ene]
        energia_tarifas.append(_build_tarifa_entry(
            tarifa,
            p1=ene[0], p2=ene[1], p3=ene[2],
            p4=ene[3], p5=ene[4], p6=ene[5]
        ))

    result['producto'] = [_build_producto_entry(product_name, potencia_tarifas, energia_tarifas)]
    return result


@app.route('/health', methods=['GET'])
def health_check():
    """Health check endpoint."""
    return jsonify({
        'status': 'healthy',
        'service': 'docling-price-tables-api',
        'version': '2.38.1'
    })


@app.route('/extract-price-tables', methods=['POST'])
def extract_price_tables():
    """
    Extract price tables from one or multiple uploaded PDF / image files.

    Request format (multipart/form-data):
    • For multiple files  -> field name "files" (use input[name="files"] or similar)
    • For single  file    -> field name "file"  (kept for backward-compatibility)

    Response JSON structure:
    {
        "success": true,
        "results": [
            {
                "fileName": "example.pdf",
                "extracted_tables": { ... }
            },
            ...
        ],
        "errors": [  // optional
            { "fileName": "bad.pdf", "error": "Could not extract any price tables" },
            ...
        ]
    }
    """

    # Gather uploaded files (support both 'files' and legacy 'file')
    uploaded_files = []
    if 'files' in request.files:
        uploaded_files = request.files.getlist('files')
    elif 'file' in request.files:
        uploaded_files = [request.files['file']]

    if not uploaded_files:
        return jsonify({'success': False, 'error': 'No file(s) provided in the request.'}), 400

    results = []
    errors = []

    for file in uploaded_files:
        if file.filename == '':
            errors.append({'fileName': '', 'error': 'Empty filename.'})
            continue

        if not allowed_file(file.filename):
            errors.append({'fileName': file.filename, 'error': 'File type not allowed.'})
            continue

        filename = secure_filename(file.filename)
        temp_filename = f"{uuid.uuid4()}_{filename}"
        filepath = os.path.join(app.config['UPLOAD_FOLDER'], temp_filename)

        # Persist temporarily
        file.save(filepath)

        # If the upload is a ZIP, iterate over contained PDFs
        if filename.lower().endswith('.zip'):
            try:
                with zipfile.ZipFile(filepath, 'r') as zf:
                    pdf_names = [n for n in zf.namelist() if n.lower().endswith('.pdf')]
                    if not pdf_names:
                        errors.append({'fileName': filename, 'error': 'ZIP does not contain any PDF files.'})
                    for inner_name in pdf_names:
                        inner_filename = secure_filename(os.path.basename(inner_name))
                        inner_temp = os.path.join(app.config['UPLOAD_FOLDER'], f"{uuid.uuid4()}_{inner_filename}")
                        with open(inner_temp, 'wb') as f_out:
                            f_out.write(zf.read(inner_name))
                        try:
                            converter = DocumentConverter()
                            result = converter.convert(inner_temp)
                            text = result.document.export_to_text()
                            tables = parse_auto_from_text(text)
                            productos = tables.get('producto', [])
                            has_any = bool(productos) and any(
                                p.get('preciosPotencia', {}).get('tarifa') or 
                                p.get('preciosEnergia', {}).get('tarifa')
                                for p in productos
                            )
                            if not tables or not has_any:
                                errors.append({'fileName': inner_filename, 'error': 'Could not extract any price tables from the document.'})
                            else:
                                results.append({'fileName': inner_filename, 'extracted_tables': tables})
                        except Exception as e:
                            app.logger.error(f"Error processing {inner_filename}: {e}")
                            errors.append({'fileName': inner_filename, 'error': f'Processing error: {str(e)}'})
                        finally:
                            try:
                                os.remove(inner_temp)
                            except Exception:
                                pass
            finally:
                try:
                    os.remove(filepath)
                except Exception:
                    pass
            continue

        try:
            converter = DocumentConverter()
            result = converter.convert(filepath)
            text = result.document.export_to_text()
            app.logger.debug(f"--- OCR Extracted Text ({filename}) ---\n{text}\n--------------------------")

            tables = parse_auto_from_text(text)
            productos = tables.get('producto', [])
            has_any = bool(productos) and any(
                p.get('preciosPotencia', {}).get('tarifa') or 
                p.get('preciosEnergia', {}).get('tarifa')
                for p in productos
            )

            if not tables or not has_any:
                errors.append({'fileName': filename, 'error': 'Could not extract any price tables from the document.'})
            else:
                results.append({'fileName': filename, 'extracted_tables': tables})
        except Exception as e:
            app.logger.error(f"Error processing {filename}: {e}")
            errors.append({'fileName': filename, 'error': f'Processing error: {str(e)}'})
        finally:
            try:
                if os.path.exists(filepath):
                    os.remove(filepath)
            except Exception as cleanup_e:
                app.logger.warning(f"Failed to remove temp file {filepath}: {cleanup_e}")

    # Build final response
    response_payload = {
        'success': bool(results),
        'results': results
    }
    if errors:
        response_payload['errors'] = errors

    status_code = 200 if results else 400
    return json_response(response_payload, status=status_code)


def parse_auto_from_text(text: str) -> dict:
    """Auto-detect document type and parse accordingly.
    
    Detects ADX, Gesternova, Total/Eleia formats based on keywords in text.
    """
    if not text:
        return _build_empty_result('UNKNOWN')
    text_lower = text.lower()
    
    if 'adx' in text_lower or 'precios campaña adx' in text_lower or 'briel cheff' in text_lower:
        return parse_adx_from_text(text)
    if 'gesternova' in text_lower or 'contigo energía' in text_lower:
        return parse_gesternova_from_text(text)
    if 'total' in text_lower or 'eleia' in text_lower or 'tde' in text_lower or 'precio clásica ter' in text_lower:
        return parse_total_from_text(text)
    
    return parse_total_from_text(text)


def _process_extraction(uploaded_files, extractor_fn):
    results = []
    errors = []

    def process_pdf(path, name):
        converter = DocumentConverter()
        result = converter.convert(path)
        exports = export_document_payload(result.document)
        text = exports.get("text") or ""
        tables = extractor_fn(text)
        return {
            'fileName': name,
            'extracted_tables': tables,
        }

    for file in uploaded_files:
        if file.filename == '':
            errors.append({'fileName': '', 'error': 'Empty filename.'})
            continue

        if not allowed_file(file.filename):
            errors.append({'fileName': file.filename, 'error': 'File type not allowed.'})
            continue

        filename = secure_filename(file.filename)
        temp_filename = f"{uuid.uuid4()}_{filename}"
        filepath = os.path.join(app.config['UPLOAD_FOLDER'], temp_filename)
        file.save(filepath)

        if filename.lower().endswith('.zip'):
            try:
                with zipfile.ZipFile(filepath, 'r') as zf:
                    pdf_names = [n for n in zf.namelist() if n.lower().endswith('.pdf')]
                    if not pdf_names:
                        errors.append({'fileName': filename, 'error': 'ZIP does not contain any PDF files.'})
                    for inner_name in pdf_names:
                        inner_filename = secure_filename(os.path.basename(inner_name))
                        inner_temp = os.path.join(app.config['UPLOAD_FOLDER'], f"{uuid.uuid4()}_{inner_filename}")
                        with open(inner_temp, 'wb') as f_out:
                            f_out.write(zf.read(inner_name))
                        try:
                            results.append(process_pdf(inner_temp, inner_filename))
                        except Exception as e:
                            app.logger.error(f"Error processing {inner_filename}: {e}")
                            errors.append({'fileName': inner_filename, 'error': f'Processing error: {str(e)}'})
                        finally:
                            try:
                                os.remove(inner_temp)
                            except Exception:
                                pass
            finally:
                try:
                    os.remove(filepath)
                except Exception:
                    pass
            continue

        try:
            results.append(process_pdf(filepath, filename))
        except Exception as e:
            app.logger.error(f"Error processing {filename}: {e}")
            errors.append({'fileName': filename, 'error': f'Processing error: {str(e)}'})
        finally:
            try:
                if os.path.exists(filepath):
                    os.remove(filepath)
            except Exception as cleanup_e:
                app.logger.warning(f"Failed to remove temp file {filepath}: {cleanup_e}")

    response_payload = {
        'success': bool(results),
        'results': results,
    }
    if errors:
        response_payload['errors'] = errors

    status_code = 200 if results else 400
    return json_response(response_payload, status=status_code)


@app.route('/extract-adx', methods=['POST'])
def extract_adx():
    """
    Extract ADX price tables into the common schema.

    Request format (multipart/form-data):
    • For multiple files  -> field name "files"
    • For single  file    -> field name "file"
    """
    uploaded_files = []
    if 'files' in request.files:
        uploaded_files = request.files.getlist('files')
    elif 'file' in request.files:
        uploaded_files = [request.files['file']]

    if not uploaded_files:
        return jsonify({'success': False, 'error': 'No file(s) provided in the request.'}), 400

    return _process_extraction(uploaded_files, parse_adx_from_text)


@app.route('/extract-gesternova', methods=['POST'])
def extract_gesternova():
    """
    Extract Gesternova price tables into the common schema.

    Request format (multipart/form-data):
    • For multiple files  -> field name "files"
    • For single  file    -> field name "file"
    """
    uploaded_files = []
    if 'files' in request.files:
        uploaded_files = request.files.getlist('files')
    elif 'file' in request.files:
        uploaded_files = [request.files['file']]

    if not uploaded_files:
        return jsonify({'success': False, 'error': 'No file(s) provided in the request.'}), 400

    return _process_extraction(uploaded_files, parse_gesternova_from_text)


@app.route('/extract-total', methods=['POST'])
def extract_total():
    """
    Extract Total/Eleia price tables into the common schema.

    Request format (multipart/form-data):
    • For multiple files  -> field name "files"
    • For single  file    -> field name "file"
    """
    uploaded_files = []
    if 'files' in request.files:
        uploaded_files = request.files.getlist('files')
    elif 'file' in request.files:
        uploaded_files = [request.files['file']]

    if not uploaded_files:
        return jsonify({'success': False, 'error': 'No file(s) provided in the request.'}), 400

    return _process_extraction(uploaded_files, parse_total_from_text)


@app.route('/extract-auto', methods=['POST'])
def extract_auto():
    """
    Auto-detect ADX vs Gesternova vs Total and extract into the common schema.

    Request format (multipart/form-data):
    • For multiple files  -> field name "files"
    • For single  file    -> field name "file"
    """
    uploaded_files = []
    if 'files' in request.files:
        uploaded_files = request.files.getlist('files')
    elif 'file' in request.files:
        uploaded_files = [request.files['file']]

    if not uploaded_files:
        return jsonify({'success': False, 'error': 'No file(s) provided in the request.'}), 400

    return _process_extraction(uploaded_files, parse_auto_from_text)


@app.route('/extract-generic', methods=['POST'])
def extract_generic():
    """
    Extract raw Docling exports plus parsed price tables for debugging new formats.

    Request format (multipart/form-data):
    • For multiple files  -> field name "files"
    • For single  file    -> field name "file"
    """
    uploaded_files = []
    if 'files' in request.files:
        uploaded_files = request.files.getlist('files')
    elif 'file' in request.files:
        uploaded_files = [request.files['file']]

    if not uploaded_files:
        return jsonify({'success': False, 'error': 'No file(s) provided in the request.'}), 400

    results = []
    errors = []

    def process_pdf(path, name):
        converter = DocumentConverter()
        result = converter.convert(path)
        exports = export_document_payload(result.document)
        text = exports.get("text") or ""
        tables = parse_auto_from_text(text) if text else _build_empty_result('UNKNOWN')
        return {
            'fileName': name,
            'extracted_tables': tables,
            'exports': exports,
        }

    for file in uploaded_files:
        if file.filename == '':
            errors.append({'fileName': '', 'error': 'Empty filename.'})
            continue

        if not allowed_file(file.filename):
            errors.append({'fileName': file.filename, 'error': 'File type not allowed.'})
            continue

        filename = secure_filename(file.filename)
        temp_filename = f"{uuid.uuid4()}_{filename}"
        filepath = os.path.join(app.config['UPLOAD_FOLDER'], temp_filename)
        file.save(filepath)

        if filename.lower().endswith('.zip'):
            try:
                with zipfile.ZipFile(filepath, 'r') as zf:
                    pdf_names = [n for n in zf.namelist() if n.lower().endswith('.pdf')]
                    if not pdf_names:
                        errors.append({'fileName': filename, 'error': 'ZIP does not contain any PDF files.'})
                    for inner_name in pdf_names:
                        inner_filename = secure_filename(os.path.basename(inner_name))
                        inner_temp = os.path.join(app.config['UPLOAD_FOLDER'], f"{uuid.uuid4()}_{inner_filename}")
                        with open(inner_temp, 'wb') as f_out:
                            f_out.write(zf.read(inner_name))
                        try:
                            results.append(process_pdf(inner_temp, inner_filename))
                        except Exception as e:
                            app.logger.error(f"Error processing {inner_filename}: {e}")
                            errors.append({'fileName': inner_filename, 'error': f'Processing error: {str(e)}'})
                        finally:
                            try:
                                os.remove(inner_temp)
                            except Exception:
                                pass
            finally:
                try:
                    os.remove(filepath)
                except Exception:
                    pass
            continue

        try:
            results.append(process_pdf(filepath, filename))
        except Exception as e:
            app.logger.error(f"Error processing {filename}: {e}")
            errors.append({'fileName': filename, 'error': f'Processing error: {str(e)}'})
        finally:
            try:
                if os.path.exists(filepath):
                    os.remove(filepath)
            except Exception as cleanup_e:
                app.logger.warning(f"Failed to remove temp file {filepath}: {cleanup_e}")

    response_payload = {
        'success': bool(results),
        'results': results,
    }
    if errors:
        response_payload['errors'] = errors

    status_code = 200 if results else 400
    return json_response(response_payload, status=status_code)


if __name__ == '__main__':
    port = int(os.environ.get('PORT', 5010))
    app.run(host='0.0.0.0', port=port, debug=False)
