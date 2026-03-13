from PIL import Image, ImageDraw, ImageFont
import os
import time

def resize_worker(name, input_queue, output_queue, job_metrics, target_width=800):
    """
    Worker de redimensionamiento concurrente (RF3)
    """
    while True:
        metadata = input_queue.get()
        if metadata is None: 
            break
        
        start_time = time.time()
        try:
            with Image.open(metadata["path"]) as img:
                ancho_original, alto_original = img.size
                
                #Fórmula de proporción requerida
                nuevo_ancho = target_width
                nuevo_alto = int(alto_original * (nuevo_ancho / ancho_original))
                
                img_resized = img.resize((nuevo_ancho, nuevo_alto), Image.Resampling.LANCZOS)
                
                #Almacenamiento con sufijo _redimensionado
                base_dir = "storage/processed"
                filename_base = os.path.splitext(metadata["filename"])[0]
                new_filename = f"{filename_base}_redimensionado.jpg"
                save_path = os.path.join(base_dir, new_filename)
                
                img_resized.save(save_path)
                
                duration = time.time() - start_time
                
                #Registro de metadatos (tiempo y worker)
                metadata.update({
                    "path": save_path,
                    "filename": new_filename,
                    "resize_duration": round(duration, 4),
                    "resize_worker": name
                })
                
                output_queue.put(metadata)
                
                #Actualización de métricas
                job_metrics["resize"]["total"] += 1
                job_metrics["resize"]["time"] += duration
                print(f" {name}: Redimensionado {new_filename} en {round(duration, 3)}s")

        except Exception as e:
            print(f" {name}: Error en redimensión: {e}")
            job_metrics["resize"]["failed"] += 1
            
        finally:
            input_queue.task_done()

def conversion_worker(name, input_queue, output_queue, job_metrics):
    """
    Worker de conversión de formato concurrente
    """
    while True:
        metadata = input_queue.get()
        if metadata is None: 
            break
        
        start_time = time.time()
        try:
            with Image.open(metadata["path"]) as img:
                #Sufijo _formato_cambiado y cambio a PNG
                filename_base = os.path.splitext(metadata["filename"])[0]
                new_filename = f"{filename_base}_formato_cambiado.png"
                save_path = os.path.join("storage/processed", new_filename)
                
                img.save(save_path, "PNG")
                
                duration = time.time() - start_time
                
                #Registro de metadatos (tiempo y worker)
                metadata.update({
                    "path": save_path,
                    "filename": new_filename,
                    "conversion_duration": round(duration, 4),
                    "conversion_worker": name
                })
                
                output_queue.put(metadata)
                
                #Actualización de métricas
                job_metrics["conversion"]["total"] += 1
                job_metrics["conversion"]["time"] += duration
                print(f" {name}: Convertido a PNG: {new_filename}")

        except Exception as e:
            print(f" {name}: Error en conversión: {e}")
            job_metrics["conversion"]["failed"] += 1
            
        finally:
            input_queue.task_done()

def watermark_worker(name, input_queue, output_queue, job_metrics):
    """
    Worker de aplicación de marca de agua concurrente
    Actualizado: Texto personalizado, centrado y tamaño ajustado.
    """
    while True:
        metadata = input_queue.get()
        if metadata is None: 
            break
        
        start_time = time.time()
        try:
            with Image.open(metadata["path"]) as img:
                # Convertimos a RGBA para permitir transparencia en el texto
                txt_layer = Image.new("RGBA", img.size, (255, 255, 255, 0))
                draw = ImageDraw.Draw(txt_layer)
                
                # Configuración del texto solicitado
                text = "Edwin, Juan, Albeiro - Primer taller SD"
                
                # Intentar cargar una fuente del sistema con tamaño mayor
                font_size = 35
                try:
                    # Intenta cargar Arial o DejaVuSans según el SO
                    font = ImageFont.truetype("arial.ttf", font_size)
                except:
                    try:
                        font = ImageFont.truetype("DejaVuSans.ttf", font_size)
                    except:
                        font = ImageFont.load_default()

                # Obtener dimensiones del texto para CENTRAR
                # textbbox retorna (izq, arriba, derecha, abajo)
                bbox = draw.textbbox((0, 0), text, font=font)
                text_width = bbox[2] - bbox[0]
                text_height = bbox[3] - bbox[1]
                
                width, height = img.size
                x = (width - text_width) // 2
                y = (height - text_height) // 2
                
                # Dibujar texto con color blanco y opacidad media (160 de 255)
                draw.text((x, y), text, font=font, fill=(255, 255, 255, 160))
                
                # Combinar la marca de agua con la imagen original
                img_rgba = img.convert("RGBA")
                combined = Image.alpha_composite(img_rgba, txt_layer)
                final_img = combined.convert("RGB") # Volver a RGB para guardar
                
                #Sufijo _marca_agua
                filename_base = os.path.splitext(metadata["filename"])[0]
                new_filename = f"{filename_base}_marca_agua.png"
                save_path = os.path.join("storage/processed", new_filename)
                
                final_img.save(save_path)
                
                duration = time.time() - start_time
                
                #Registro de metadatos finales
                metadata.update({
                    "path": save_path,
                    "filename": new_filename,
                    "watermark_duration": round(duration, 4),
                    "watermark_worker": name
                })
                
                #Actualización de métricas por etapa
                job_metrics["watermark"]["total"] += 1
                job_metrics["watermark"]["time"] += duration
                print(f" {name}: Marca de agua centrada en {new_filename}")

        except Exception as e:
            print(f" {name}: Error en marca de agua: {e}")
            job_metrics["watermark"]["failed"] += 1
            
        finally:
            input_queue.task_done()