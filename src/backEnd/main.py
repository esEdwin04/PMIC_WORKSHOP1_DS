import os
import uuid
import time
from datetime import datetime
from typing import List
from fastapi import FastAPI, BackgroundTasks
from pydantic import BaseModel
from fastapi.middleware.cors import CORSMiddleware 

from core.pipeline import start_pipeline

app = FastAPI(title="PMIC - API de Procesamiento ACME")

# Configuración de CORS para desarrollo local y posibles despliegues
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Setup de persistencia local (File System)
def check_storage_structure():
    """Garantiza que existan los directorios de trabajo para no romper el I/O del pipeline"""
    folders = ["storage/temp_originals", "storage/processed"]
    for folder in folders:
        if not os.path.exists(folder):
            os.makedirs(folder, exist_ok=True)

check_storage_structure()

# Schemas para validación de payloads (Pydantic)
class WorkerConfig(BaseModel):
    download: int
    resize: int
    conversion: int
    watermark: int

class ProcessRequest(BaseModel):
    urls: List[str]
    workers: WorkerConfig

# Volátil: Base de datos en memoria para tracking de jobs en tiempo de ejecución
# TODO: Mover a Redis o DB persistente si el volumen crece
jobs_db = {}

@app.get("/")
def read_root():
    return {"status": "Online", "message": "Plataforma PMIC de ACME lista."}

@app.post("/process")
async def create_process(request: ProcessRequest, background_tasks: BackgroundTasks):
    job_id = str(uuid.uuid4())
    ahora = datetime.now()
    
    # Inicializamos el objeto de seguimiento con timestamps y contadores en cero
    jobs_db[job_id] = {
        "job_id": job_id,
        "start_time": time.time(),
        "start_time_str": ahora.strftime("%d/%m/%Y %H:%M:%S"),
        "end_time_str": None,
        "total_urls": len(request.urls),
        "global_summary": {"total_failed": 0},
        "metrics": {
            "download": {"total": 0, "failed": 0, "time": 0.0},
            "resize": {"total": 0, "failed": 0, "time": 0.0},
            "conversion": {"total": 0, "failed": 0, "time": 0.0},
            "watermark": {"total": 0, "failed": 0, "time": 0.0}
        }
    }

    # Despacho asíncrono del pipeline para no bloquear el event loop de FastAPI
    background_tasks.add_task(
        start_pipeline, 
        request.urls, 
        request.workers, 
        jobs_db[job_id]["metrics"],
        jobs_db[job_id]["global_summary"]
    )

    return {
        "job_id": job_id,
        "message": "Pipeline iniciado con éxito.",
        "files_count": len(request.urls)
    }

@app.get("/status/{job_id}")
async def get_status(job_id: str):
    if job_id not in jobs_db:
        return {"error": "El ID proporcionado no existe en el registro volátil."}
    
    job = jobs_db[job_id]
    ahora_timestamp = time.time()
    
    # Variables de control para determinar el estado del job
    total_recibidas = job["total_urls"]
    total_fallidas = job["global_summary"]["total_failed"]
    total_exitos_finales = job["metrics"]["watermark"]["total"]
    total_finalizados = total_exitos_finales + total_fallidas
    
    # Lógica de estados del flujo
    if total_recibidas == 0:
        estado = "FALLIDO"
    elif total_finalizados < total_recibidas:
        estado = "EN_PROCESO"
    else:
        # El proceso terminó, cerramos el timestamp final si no existe
        if job["end_time_str"] is None:
            job["end_time_str"] = datetime.now().strftime("%d/%m/%Y %H:%M:%S")
            
        if total_fallidas == total_recibidas:
            estado = "FALLIDO"
        elif total_fallidas > 0:
            estado = "COMPLETADO_CON_ERRORES"
        else:
            estado = "COMPLETADO"

    tiempo_transcurrido_ms = (ahora_timestamp - job["start_time"]) * 1000
    
    # Helpers para formateo de métricas
    def get_avg_ms(stage):
        succeded = job["metrics"][stage]["total"]
        if succeded > 0:
            avg = (job["metrics"][stage]["time"] / succeded) * 1000
            return round(avg, 2)
        return 0

    def get_stage_stats(stage):
        return {
            "total_procesados": job["metrics"][stage]["total"],
            "total_fallidos": job["metrics"][stage]["failed"],
            "tiempo_acumulado": round(job["metrics"][stage]["time"] * 1000, 2),
            "tiempo_promedio": get_avg_ms(stage)
        }

    progreso_val = (total_finalizados / total_recibidas * 100) if total_recibidas > 0 else 0

    # Response Object: Mezclamos resumen global con detalles por etapa
    return {
        "id": job_id,
        "estado": estado,
        "progreso": f"{progreso_val:.1f}%",
        "tiempo_total_ejecucion": round(tiempo_transcurrido_ms, 0),
        "fecha_inicio": job["start_time_str"],
        "fecha_fin": job["end_time_str"] or "Procesando...",
        "cantidad_errores": total_fallidas,
        "resumen_global": {
            "total_recibidas": total_recibidas,
            "total_fallidas": total_fallidas
        },
        "detalles_por_tarea": {
            "descargas": get_stage_stats("download"),
            "redimensionamiento": get_stage_stats("resize"),
            "marca_agua": get_stage_stats("watermark")
        },
        # Campos de legacy para no romper el frontend anterior
        "tiempos_promedio_por_etapa": {
            "descarga": get_avg_ms("download"),
            "redimension": get_avg_ms("resize"),
            "conversion": get_avg_ms("conversion"),
            "marca_agua": get_avg_ms("watermark")
        },
        "conteo_exito_por_etapa": {
            "descarga": job["metrics"]["download"]["total"],
            "redimension": job["metrics"]["resize"]["total"],
            "conversion": job["metrics"]["conversion"]["total"],
            "marca_agua": total_exitos_finales
        }
    }