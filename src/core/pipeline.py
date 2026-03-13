import queue
import threading
from core.download_worker import download_worker
from core.process_workers import resize_worker, conversion_worker, watermark_worker

def start_pipeline(urls, configs, job_metrics, global_summary):
    """
    Orquestador del pipeline concurrente
    """
    # Definición de colas
    download_q = queue.Queue()
    resize_q = queue.Queue()
    conversion_q = queue.Queue()
    watermark_q = queue.Queue()

    # Iniciar Workers (Hilos)
    # Descarga
    for i in range(configs.download):
        threading.Thread(target=download_worker, args=(f"DL-{i+1}", download_q, resize_q, job_metrics, global_summary), daemon=True).start()

    # Redimensión
    for i in range(configs.resize):
        threading.Thread(target=resize_worker, args=(f"RS-{i+1}", resize_q, conversion_q, job_metrics), daemon=True).start()

    # Conversión
    for i in range(configs.conversion):
        threading.Thread(target=conversion_worker, args=(f"CV-{i+1}", conversion_q, watermark_q, job_metrics), daemon=True).start()

    # Marca de Agua
    for i in range(configs.watermark):
        threading.Thread(target=watermark_worker, args=(f"WM-{i+1}", watermark_q, None, job_metrics), daemon=True).start()

    # Cargar url iniciales
    for url in urls:
        download_q.put(url)