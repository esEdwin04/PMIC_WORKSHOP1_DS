import threading
import requests
import os
import time
from datetime import datetime

def download_worker(name, input_queue, output_queue, job_metrics, global_summary):
    """
    Worker de descarga concurrente (RF2) 
    """
    while True:
        url = input_queue.get()
        if url is None:  # Señal de parada
            break
        
        start_time = time.time()
        try:
            # Intentar la descarga con un timeout para evitar bloqueos
            response = requests.get(url, timeout=10)
            
            # Verificar si la respuesta fue exitosa (200 OK)
            if response.status_code == 200:
                filename = os.path.basename(url)
                # Asegurar que el nombre de archivo no sea vacío por urls extrañas
                if not filename:
                    filename = f"img_{int(time.time())}.jpg"
                
                filepath = os.path.join("storage/temp_originals", filename)
                
                # Almacenar temporalmente en disco 
                with open(filepath, 'wb') as f:
                    f.write(response.content)
                
                duration = time.time() - start_time
                size_mb = len(response.content) / (1024 * 1024)

                # Metadatos requeridos por el RF2
                # Nombre, fecha, tamaño MB, tiempo descarga y nombre del worker
                metadata = {
                    "filename": filename,
                    "path": filepath,
                    "download_date": datetime.now().isoformat(),
                    "size_mb": round(size_mb, 2),
                    "duration": round(duration, 4),
                    "worker_name": name
                }

                # Pasar a la cola de redimensionamiento
                output_queue.put(metadata)
                
                # Actualizar métricas por etapa 
                job_metrics["download"]["total"] += 1
                job_metrics["download"]["time"] += duration
                
            else:
                # Si el status no es 200, registrar como fallo 
                print(f" {name}: Error HTTP {response.status_code} en {url}")
                job_metrics["download"]["failed"] += 1
                global_summary["total_failed"] += 1

        except Exception as e:
            # Captura de errores de red, DNS o disco para el RF6
            print(f" {name}: Excepción descargando {url}: {str(e)}")
            job_metrics["download"]["failed"] += 1
            global_summary["total_failed"] += 1
        
        finally:
            input_queue.task_done()