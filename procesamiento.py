"""
Procesamiento Secuencial vs Paralelo de datos estructurados (CSV) y no estructurados (logs)
Trabajo Final - Programación Distribuida y Concurrente
Katherine Molina
"""

import csv
import re
import time
import random
import string
import os
from concurrent.futures import ProcessPoolExecutor, as_completed
from multiprocessing import cpu_count

# ─────────────────────────────────────────
# GENERACIÓN DE DATOS DE PRUEBA
# ─────────────────────────────────────────

def generar_csv(path, filas=200_000):
    """Genera un CSV con datos de ventas simulados."""
    with open(path, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["id", "producto", "cantidad", "precio_unitario"])
        for i in range(filas):
            writer.writerow([
                i,
                random.choice(["Laptop", "Mouse", "Teclado", "Monitor", "Auriculares"]),
                random.randint(1, 50),
                round(random.uniform(10.0, 1500.0), 2),
            ])

def generar_logs(path, lineas=300_000):
    """Genera un archivo de logs con entradas simuladas."""
    niveles = ["INFO", "WARNING", "ERROR", "DEBUG"]
    with open(path, "w") as f:
        for i in range(lineas):
            nivel = random.choice(niveles)
            msg = "".join(random.choices(string.ascii_lowercase + " ", k=40))
            f.write(f"2024-01-01 {i%24:02d}:{i%60:02d}:{i%60:02d} [{nivel}] {msg}\n")

# ─────────────────────────────────────────
# PROCESAMIENTO DE CSV
# ─────────────────────────────────────────

def calcular_total_fila(fila):
    """Calcula el total (cantidad * precio) de una fila del CSV."""
    try:
        return float(fila["cantidad"]) * float(fila["precio_unitario"])
    except (ValueError, KeyError):
        return 0.0

def procesar_chunk_csv(chunk):
    """Procesa un bloque de filas CSV y devuelve la suma de totales."""
    return sum(calcular_total_fila(fila) for fila in chunk)

def leer_csv_en_chunks(path, tam_chunk=10_000):
    """Lee un CSV y lo divide en chunks de diccionarios."""
    chunks = []
    with open(path, newline="") as f:
        reader = csv.DictReader(f)
        chunk = []
        for fila in reader:
            chunk.append(fila)
            if len(chunk) == tam_chunk:
                chunks.append(chunk)
                chunk = []
        if chunk:
            chunks.append(chunk)
    return chunks

def csv_secuencial(path):
    """Suma todos los totales de ventas de forma secuencial."""
    total = 0.0
    with open(path, newline="") as f:
        reader = csv.DictReader(f)
        for fila in reader:
            total += calcular_total_fila(fila)
    return total

def csv_paralelo(path, workers=None):
    """Suma todos los totales de ventas usando múltiples procesos."""
    if workers is None:
        workers = cpu_count()
    chunks = leer_csv_en_chunks(path)
    total = 0.0
    with ProcessPoolExecutor(max_workers=workers) as executor:
        futuros = [executor.submit(procesar_chunk_csv, chunk) for chunk in chunks]
        for futuro in as_completed(futuros):
            total += futuro.result()
    return total

# ─────────────────────────────────────────
# PROCESAMIENTO DE LOGS
# ─────────────────────────────────────────

PATRON_ERROR = re.compile(r"\[ERROR\]")

def contar_errores_en_lineas(lineas):
    """Cuenta cuántas líneas contienen el nivel ERROR."""
    return sum(1 for linea in lineas if PATRON_ERROR.search(linea))

def leer_logs_en_chunks(path, tam_chunk=20_000):
    """Divide el archivo de logs en bloques de líneas."""
    with open(path) as f:
        todas = f.readlines()
    return [todas[i:i + tam_chunk] for i in range(0, len(todas), tam_chunk)]

def logs_secuencial(path):
    """Cuenta líneas ERROR de forma secuencial."""
    with open(path) as f:
        return sum(1 for linea in f if PATRON_ERROR.search(linea))

def logs_paralelo(path, workers=None):
    """Cuenta líneas ERROR usando múltiples procesos."""
    if workers is None:
        workers = cpu_count()
    chunks = leer_logs_en_chunks(path)
    total = 0
    with ProcessPoolExecutor(max_workers=workers) as executor:
        futuros = [executor.submit(contar_errores_en_lineas, chunk) for chunk in chunks]
        for futuro in as_completed(futuros):
            total += futuro.result()
    return total

# ─────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────

def medir(nombre, funcion, *args):
    """Ejecuta una función, mide su tiempo y retorna (resultado, segundos)."""
    t0 = time.perf_counter()
    resultado = funcion(*args)
    t1 = time.perf_counter()
    duracion = round(t1 - t0, 4)
    print(f"  [{nombre}] resultado={resultado}  tiempo={duracion}s")
    return resultado, duracion

if __name__ == "__main__":
    CSV_PATH = "ventas.csv"
    LOG_PATH = "sistema.log"
    WORKERS = cpu_count()

    print(f"\n{'='*55}")
    print(f" Cores disponibles: {WORKERS}")
    print(f"{'='*55}\n")

    # Generar datos si no existen
    if not os.path.exists(CSV_PATH):
        print("Generando CSV (200.000 filas)...")
        generar_csv(CSV_PATH)
    if not os.path.exists(LOG_PATH):
        print("Generando logs (300.000 líneas)...")
        generar_logs(LOG_PATH)

    # ── Benchmark CSV ──
    print("── Procesamiento CSV ──")
    _, t_csv_seq = medir("Secuencial", csv_secuencial, CSV_PATH)
    _, t_csv_par = medir("Paralelo  ", csv_paralelo,   CSV_PATH, WORKERS)
    speedup_csv = round(t_csv_seq / t_csv_par, 2) if t_csv_par > 0 else "N/A"
    print(f"  Speedup CSV: {speedup_csv}x\n")

    # ── Benchmark Logs ──
    print("── Procesamiento Logs ──")
    _, t_log_seq = medir("Secuencial", logs_secuencial, LOG_PATH)
    _, t_log_par = medir("Paralelo  ", logs_paralelo,   LOG_PATH, WORKERS)
    speedup_log = round(t_log_seq / t_log_par, 2) if t_log_par > 0 else "N/A"
    print(f"  Speedup Logs: {speedup_log}x\n")

    print("Procesamiento completado.")
