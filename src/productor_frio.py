"""
Vamos a realizar la importacion de librerias necesarias para la elaboración de este script
"""
import json # Importamos esta libreria para transformar diccionarios en cadenas de texto con formato JSON
import random # Esta funcion nos permite generar numeros aleatorios
import time # Nos proporciona la funcion sleep() para pausar la ejecución medio segundo entre mensajes
from datetime import datetime, timezone # De la libreria datetime vamos a importar datetime y timezone para obtener la fecha y hora actual UTC
from kafka import KafkaProducer # Importamos la clase principal del cliente kafka-python-ng que se encarga de abrir conexiones TCP con los brokers y gestionar buffers internos

"""
Constantes y datos inciales
"""
TOPIC = "telemetria-frio" # Definimos el flujo lógico en Kafka donde se van a publicar los datos
BOOTSTRAP_SERVERS = ["localhost:9092"] # Lista de puntos de entrada iniciales al clúster.
VEHICULOS = ["CAM-01", "CAM-02", "CAM-03", "CAM-04"] # Lista que contiene los 4 ID de los camiones
TOTAL_EVENTOS = 60 # La cantidad total de lecturas que emitirá el bucle principal

# Declaramos un diccionario que almacena la latitud y longitud inicial de cada camión
POSICIONES_BASE = {
    "CAM-01": [37.3891, -5.9845],
    "CAM-02": [37.2875, -5.9220],
    "CAM-03": [37.4102, -6.0012],
    "CAM-04": [37.3510, -5.8504]
}

"""
Planificacion determinista de anomalías
"""
num_anomalias_objetivo = random.randint(6, 10) # Elegimos un numero entero aleatorio entre 6 y 10 que determinarán cuantas roturas de cadena de frío ocurrirán en total
indices_anomalias = set(random.sample(range(TOTAL_EVENTOS), num_anomalias_objetivo)) # Creamos una muestra de indices de entre 0 y 59, con random.sample nos garantiza que nunca se repitan numeros

"""
Instalación y configuración del KafkaProduer
"""
producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS, # Indicamos al cliente donde localizar el brocker inicial
    acks="all", # Garantía maxima de durabilidad
    key_serializer = lambda k: k.encode("utf-8"), # Esta funcion anónima toma las claves del diccionario y las convierte a bytes en codificacion utf-8
    value_serializer = lambda v: json.dumps(v).encode("utf-8"), # Coge el diccionario y lo pasa a una cadena JSON, esa cadena la transforma en bytes UTF-8 para enviarla por la red 
)

"Cabecera de ejecución y contador"
print(f"Iniciando envío de {TOTAL_EVENTOS} eventos al topic '{TOPIC}'...")
print(f"Anomalías programadas para esta ejecución: {num_anomalias_objetivo}\n")

contador_anomalias = 0 # Creamos un contador que contará las anomalías efectivamente emitidas para el resumen final

"""
Bucle principal de generación y envío
"""
try:
    for i in range(TOTAL_EVENTOS):
        vehiculo = VEHICULOS[i % len(VEHICULOS)]
        if i in indices_anomalias:
            temp_c = round(random.uniform(-17.5, -14.0), 1)
            contador_anomalias += 1
            marca_alerta = " [ANOMALÍA]"
        else:
            temp_c = round(random.uniform(-22.5, -18.5), 1)
            marca_alerta = ""

        POSICIONES_BASE[vehiculo][0] = round(POSICIONES_BASE[vehiculo][0] + random.uniform(-0.0015, 0.0015), 4)
        POSICIONES_BASE[vehiculo][1] = round(POSICIONES_BASE[vehiculo][1] + random.uniform(-0.0015, 0.0015), 4)

        # Contruimos la estructura obligatoria que debe de tener el JSON en cada evento
        evento = {
            "vehiculo": vehiculo,
            "temp_c": temp_c,
            "lat": POSICIONES_BASE[vehiculo][0],
            "lon": POSICIONES_BASE[vehiculo][1],
            "timestamp_iso": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ") # Obtenemos al instante el UTC actual y lo formateamos siguiendo el estandar ISO 8601 terminado en Z
        }

        """
        Encola el mensaje de forma asincrona. El particionador de Kafka aplica el algoritmo Murmur2 sobre los bytes de la matrícula.
        Esto nos garantiza de que todos los eventos de un mismo camion vayan siempre a la misma particion preservando así su orden cronoloigco estricto
        """
        future = producer.send(TOPIC, key = vehiculo, value = evento)
        # Convierte el envío en Sincrono bloqueando la ejecución hasta que el broker confirma la escritura 'ask = all' o lanza una excepcion si pasan 10 segundos
        record_metadata = future.get(timeout = 10)

        # Mostramos la traza alineada en columnas
        print(
            f"[{i + 1:02d}/{TOTAL_EVENTOS}] Vehículo: {vehiculo} | "
            f"Temp: {temp_c:>5}°C{marca_alerta:<11} | "
            f"Partición: {record_metadata.partition} | "
            f"Offset: {record_metadata.offset}"
        )

        # Detenemos el hilo medio segundo antes de procesar la siguiente lectura
        time.sleep(0.5)

        """
        Manejo de interrupciones y cierre
        """
except KeyboardInterrupt:
    print("\nEjecución interrumpida manualmente por el usuario.")
finally:
    producer.flush()
    producer.close()
    print(f"Resumen de emisión finalizado")
    print(f"\nTotal de eventos enviados : {i + 1 if 'i' in locals() else 0}")
    print(f"Total anomalías emitidas  : {contador_anomalias} (temp_c > -18.0 °C)")