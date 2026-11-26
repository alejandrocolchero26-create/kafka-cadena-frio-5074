"""
Vamos a realizar la importacion de librerias necesarias para la elaboración de este script
"""
import json
import os
import time
from kafka import KafkaConsumer

TOPIC = "telemetria-frio"
GRUPO_ID = "grupo-alertas-frio"
BOOTSTRAP_SERVERS = ["localhost:9092"]
UMBRAL_CRITICO = -18.0
RUTA_LOG_ALERTAS = os.path.join("evidencias", "alertas_detectadas.log")

# Nos aseguramos de que la carpeta evidencias exista antes de abrir el fichero
os.makedirs(os.path.dirname(RUTA_LOG_ALERTAS), exist_ok = True)

# ID del proceso actual para distinguir instancias durante el rebalanceo
worker_id = f"Worker-{os.getpid()}"

# Suscripcion y configuracion obligatoria (earliest + commit manual)
consumer = KafkaConsumer(
    TOPIC, 
    bootstrap_servers = BOOTSTRAP_SERVERS,
    group_id = GRUPO_ID,
    auto_offset_reset = "earliest",
    enable_auto_commit = False,
    key_deserializer = lambda k: k.decode("utf-8") if k else None,
    value_deserializer = lambda v: json.loads(v.decode("utf-8")),
)

print(f"[{worker_id} Iniciado y suscrito al topic '{TOPIC} (Group: '{GRUPO_ID}')']")
print(f"[{worker_id}] Esperando eventos de telemetría (Ctrl + C para detener)...\n")

try:
    # Abrimos el fichero de evidencias en modo append ('a') con codificación UTF-8
    with open(RUTA_LOG_ALERTAS, mode="a", encoding="utf-8") as log_file:
        for message in consumer:
            evento = message.value
            vehiculo = message.key if message.key else evento.get("vehiculo", "DESCONOCIDO")
            temp_c = evento.get("temp_c")

            # Validación defensiva por si hubiera algún mensaje antiguo con temp_c booleano
            if isinstance(temp_c, bool) or temp_c is None:
                consumer.commit()
                continue

            # Impresión por consola de partición, offset, clave y temperatura
            print(
                f"[{worker_id}] Partición: {message.partition} | "
                f"Offset: {message.offset:>3} | "
                f"Vehículo: {vehiculo} | "
                f"Temp: {temp_c:>5}°C"
            )

            # Detección de rotura de cadena de frío (temp_c > -18.0)
            if temp_c > UMBRAL_CRITICO:
                print(
                    f"ALERTA CADENA DE FRÍO - {worker_id}] "
                    f"Vehículo {vehiculo} alcanzó {temp_c}°C "
                    f"(Partición {message.partition}, Offset {message.offset})"
                )

                linea_alerta = (
                    f"[ALERTA] Worker={worker_id} | Particion={message.partition} | "
                    f"Offset={message.offset} | Vehiculo={vehiculo} | "
                    f"Temp_C={temp_c} | Lat={evento.get('lat')} | "
                    f"Lon={evento.get('lon')} | Timestamp={evento.get('timestamp_iso')}\n"
                )
                log_file.write(linea_alerta)
                log_file.flush()  # Vaciado inmediato a disco antes del commit

            # Confirmación manual del offset tras procesar y persistir (at-least-once)
            consumer.commit()

            # Pequeña pausa opcional para facilitar la observación en tiempo real
            time.sleep(0.15)

except KeyboardInterrupt:
    print(f"\n[{worker_id}] Detencion solicitada por el usuario. Cerrando consumidor...")
finally:
    consumer.close()
    print(f"[{worker_id}] Conexión cerrada limpiamente.")