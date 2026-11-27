# Migración a Apache Kafka 4.0 (KRaft)

**Laboratorio AEE | Módulo 5074 - Sistemas de Big Data**  
Curso de Especialización en Inteligencia Artificial y Big Data (RD 279/2021)

---

## 1. Descripción del proyecto

Este laboratorio desarrolla una arquitectura de ingestión de datos en tiempo real con **Apache Kafka 4.0 en modo KRaft**, utilizando Docker y Python.

El escenario se sitúa en FríoSur Logística S. L., empresa especializada en el transporte frigorífico de productos farmacéuticos y alimentarios.

Anteriormente, cada camión enviaba pequeños ficheros CSV cada minuto directamente a un clúster Hadoop HDFS. Esta arquitectura presentaba dos problemas:

- **Small Files Problem:** la acumulación de miles de pequeños ficheros provocaba una sobrecarga de metadatos en el NameNode de HDFS.
- **Retraso en las alertas:** los procesos batch tardaban horas en detectar temperaturas superiores a `-18.0 °C`, poniendo en riesgo la cadena de frío.

Para solucionarlos se implementa una arquitectura basada en eventos que recibe, distribuye y procesa telemetría en tiempo real.

---

## 2. Objetivos

- Desplegar Apache Kafka 4.0 con KRaft, sin ZooKeeper.
- Crear y administrar un topic con múltiples particiones.
- Implementar un productor Python con serialización JSON y particionado por clave.
- Garantizar el orden de los eventos de cada vehículo.
- Implementar consumidores dentro de un Consumer Group.
- Configurar confirmaciones manuales de offsets para semántica at-least-once.
- Provocar un rebalance y comprobar la reasignación de particiones.
- Preparar la arquitectura para una futura integración con Apache Spark Structured Streaming.

---

## 3. Arquitectura del sistema

```text
        FLOTA DE CAMIONES
       CAM-01 | CAM-02
       CAM-03 | CAM-04
              |
              v
     +-------------------+
     | productor_frio.py |
     | Productor Python  |
     +-------------------+
              |
              | JSON + clave vehiculo
              v
     +----------------------------+
     |      Apache Kafka 4.0      |
     |           KRaft            |
     |                            |
     | Topic: telemetria-frio     |
     | Partición 0                |
     | Partición 1                |
     | Partición 2                |
     +----------------------------+
              |
              v
     +----------------------------+
     | Consumer Group             |
     | grupo-alertas-frio         |
     +-------------+--------------+
                   |
          +--------+--------+
          |                 |
          v                 v
    Consumidor A       Consumidor B
          |                 |
          +--------+--------+
                   |
                   v
     evidencias/alertas_detectadas.log

     FUTURA INTEGRACIÓN
     Apache Spark Structured Streaming
                    |
                    v
              HDFS / Parquet
```

---

## 4. Requisitos previos

| Herramienta | Requisito |
|---|---|
| Docker Desktop / Docker Engine | Instalado y funcionando |
| Docker Compose | Versión 2 o superior |
| Python | 3.10 o superior |
| Git | Instalado y configurado |
| GitHub | Cuenta activa |
| Terminales | Al menos 3 ventanas |

---

## 5. Estructura del repositorio

```text
kafka-cadena-frio-5074/
├── docker-compose.yml
├── README.md
├── src/
│   ├── productor_frio.py
│   └── consumidor_alertas.py
└── evidencias/
    ├── E1_topic_describe.png
    ├── E2_productor_salida.png
    ├── E3A_group_antes_fallo.png
    ├── E3B_group_despues_fallo.png
    └── alertas_detectadas.log
```

---

## 6. Instalación y configuración

### 6.1. Clonar el repositorio

```bash
git clone https://github.com/USUARIO/kafka-cadena-frio-5074.git
cd kafka-cadena-frio-5074
```

Sustituir `USUARIO` por el nombre de usuario correspondiente.

### 6.2. Crear el entorno virtual

**Windows:**

```powershell
python -m venv venv
venv\Scripts\activate
```

**Linux o macOS:**

```bash
python3 -m venv venv
source venv/bin/activate
```

### 6.3. Instalar la dependencia Python

El proyecto utiliza `kafka-python-ng`:

```bash
pip install kafka-python-ng
```

---

## 7. Despliegue de Apache Kafka 4.0 (KRaft)

### 7.1. Configuración de Docker Compose

El fichero [`docker-compose.yml`](docker-compose.yml) utiliza la imagen oficial `apache/kafka:4.0.0`, habilita KRaft en modo combinado (broker y controller) y expone el puerto `9092`.

El clúster usa un solo nodo y, por ello, todas las variables de replicación se configuran con factor `1`.

### 7.2. Arrancar Kafka

Desde la raíz del proyecto:

```bash
docker compose up -d
```

Comprobar el contenedor:

```bash
docker ps
docker logs friosur-kafka
```

El contenedor debe estar en ejecución y no debe mostrar errores de inicialización.

### 7.3. Crear el topic

```bash
docker exec -it friosur-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic telemetria-frio \
  --partitions 3 \
  --replication-factor 1
```

### 7.4. Comprobar las particiones

```bash
docker exec -it friosur-kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic telemetria-frio
```

El resultado debe mostrar las tres particiones:

- Partition 0
- Partition 1
- Partition 2

**Evidencia E1:**

![Descripción del topic telemetria-frio](evidencias/E1_topic_describe.png)

---

## 8. Implementación del productor Python

El script [`src/productor_frio.py`](src/productor_frio.py) simula el envío de información de cuatro camiones frigoríficos:

- CAM-01
- CAM-02
- CAM-03
- CAM-04

### 8.1. Requisitos de funcionamiento

El productor implementado cumple las siguientes condiciones:

1. Se conecta a Kafka mediante `localhost:9092`.
2. Configura `acks="all"`.
3. Envía 60 eventos.
4. Introduce una pausa de 0.5 segundos entre mensajes.
5. Serializa los eventos en formato JSON.
6. Utiliza el identificador del vehículo como clave de partición.
7. Programa entre 6 y 10 anomalías de temperatura.
8. Muestra el vehículo, temperatura, partición y offset.

### 8.2. Estructura de los eventos

Ejemplo de evento:

```json
{
  "vehiculo": "CAM-01",
  "temp_c": -19.4,
  "lat": 37.3891,
  "lon": -5.9845,
  "timestamp_iso": "2026-11-23T19:30:05Z"
}
```

Una temperatura superior a `-18.0 °C` se considera una anomalía.

### 8.3. Ejecutar el productor

Con Kafka funcionando:

```bash
python src/productor_frio.py
```

El productor mantiene los eventos de un mismo vehículo en una única partición, gracias al uso de `vehiculo` como clave.

Al finalizar aparece un resumen con el número total de eventos enviados y anomalías emitidas.

**Evidencia E2:**

![Salida del productor](evidencias/E2_productor_salida.png)

---

## 9. Implementación del consumidor de alertas

El script [`src/consumidor_alertas.py`](src/consumidor_alertas.py) detecta temperaturas que superen el límite establecido y registra las alertas.

### 9.1. Configuración del consumidor

| Parámetro | Valor |
|---|---|
| `bootstrap_servers` | `localhost:9092` |
| `group_id` | `grupo-alertas-frio` |
| `auto_offset_reset` | `earliest` |
| `enable_auto_commit` | `False` |
| Topic | `telemetria-frio` |

### 9.2. Funcionamiento

Por cada evento recibido:

1. Muestra la partición y el offset.
2. Muestra la clave del mensaje (vehículo).
3. Muestra la temperatura registrada.
4. Comprueba si `temp_c > -18.0`.
5. Muestra una alerta destacada si existe una anomalía.
6. Guarda los datos de la alerta en `evidencias/alertas_detectadas.log`.
7. Abre el fichero en modo append y utiliza `flush()`.
8. Ejecuta `consumer.commit()` después de procesar el mensaje.

La confirmación manual permite implementar una semántica at-least-once.

### 9.3. Ejecutar los consumidores

Abrir dos terminales diferentes.

**Terminal 1 - Consumidor A:**

```bash
python src/consumidor_alertas.py
```

**Terminal 2 - Consumidor B:**

```bash
python src/consumidor_alertas.py
```

Ambos consumidores pertenecen al grupo `grupo-alertas-frio`.

### 9.4. Comprobar el reparto de particiones

Abrir una tercera terminal y ejecutar:

```bash
docker exec -it friosur-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group grupo-alertas-frio
```

Con tres particiones y dos consumidores, una instancia recibe dos particiones y la otra recibe una.

**Evidencia E3-A - antes del fallo:**

![Estado del consumer group antes del fallo](evidencias/E3A_group_antes_fallo.png)

---

## 10. Prueba de rebalance y recuperación

El objetivo de esta prueba es comprobar que Kafka redistribuye las particiones cuando desaparece uno de los consumidores.

### 10.1. Procedimiento

1. Mantener activos los dos consumidores.
2. Ejecutar el productor desde una tercera terminal:

   ```bash
   python src/productor_frio.py
   ```

3. Esperar a que se hayan enviado aproximadamente entre 25 y 30 mensajes.
4. Detener bruscamente uno de los consumidores mediante `Ctrl+C`.
5. Observar cómo Kafka detecta la desconexión.
6. Esperar a que finalice el rebalance.
7. Comprobar que el consumidor superviviente continúa procesando mensajes.

### 10.2. Comprobar el estado final

Ejecutar nuevamente:

```bash
docker exec -it friosur-kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group grupo-alertas-frio
```

El resultado esperado es:

- Un único consumidor activo.
- Las tres particiones asignadas al consumidor superviviente.
- Lag final igual a `0`, una vez consumidos todos los mensajes y confirmados sus offsets.

**Evidencia E3-B - después del fallo:**

![Estado del consumer group después del fallo](evidencias/E3B_group_despues_fallo.png)

### 10.3. Comprobar las alertas

Revisar [`evidencias/alertas_detectadas.log`](evidencias/alertas_detectadas.log).

El fichero contiene una línea por cada temperatura detectada por encima del umbral. En la ejecución de evidencia se registraron seis anomalías.

**Evidencia E4 - alertas detectadas:**

```text
[ALERTA] Worker=Worker-15004 | Particion=2 | Offset=46 | Vehiculo=CAM-01 | Temp_C=-16.5 | Lat=37.3879 | Lon=-5.9841 | Timestamp=2026-11-26T19:48:50Z
[ALERTA] Worker=Worker-15560 | Particion=1 | Offset=96 | Vehiculo=CAM-02 | Temp_C=-14.2 | Lat=37.2876 | Lon=-5.9223 | Timestamp=2026-11-26T19:48:56Z
[ALERTA] Worker=Worker-15560 | Particion=0 | Offset=49 | Vehiculo=CAM-03 | Temp_C=-15.1 | Lat=37.4089 | Lon=-5.9998 | Timestamp=2026-11-26T19:48:59Z
[ALERTA] Worker=Worker-15560 | Particion=1 | Offset=102 | Vehiculo=CAM-02 | Temp_C=-17.4 | Lat=37.2878 | Lon=-5.9234 | Timestamp=2026-11-26T19:49:02Z
[ALERTA] Worker=Worker-15560 | Particion=0 | Offset=51 | Vehiculo=CAM-03 | Temp_C=-16.1 | Lat=37.4112 | Lon=-5.9986 | Timestamp=2026-11-26T19:49:03Z
[ALERTA] Worker=Worker-15004 | Particion=2 | Offset=53 | Vehiculo=CAM-01 | Temp_C=-16.2 | Lat=37.3871 | Lon=-5.9875 | Timestamp=2026-11-26T19:49:04Z
```

---

## 11. Análisis arquitectónico

### HDFS frente a Kafka: ¿Cómo soluciona esta arquitectura el Small Files Problem que sufría el NameNode de HDFS en FríoSur Logística? 
Como bien sabemos el problema que tienen los Small Files Problem con HDFS es que aunque los ficheros ocupen poco espacio como su nombre indica, cada uno necesita metadatos que el NameNode debe gestionar y mantener en memoria. En el momento en el que se acumulan miles de ficheros pequeños, aumenta la carga de trabajo del NameNode y reduce la eficiencia del sistema.

Con Kafka cambiamos la forma de recibir los datos ya que en lugar de generar un fichero por cada lectura de temperatura, los camiones envían sus eventos a topic _telemetria-frio_ y Kafka almacena estos mensajes de forma secuencial en logs distribuidos en sus particiones, agrupandolos por segmentos. Esto evita tener que crear miles de pequeños ficheros durante la ingestión y permite que los datos se procesen de forma continua mediante consumidores.

### Claves y paralelismo: ¿Qué ocurriría con el orden cronológico de los camiones si elimináramos el parámetro key del productor? Y si conectáramos una 4.ª instancia al grupo grupo-alertas-frio manteniendo 3 particiones, ¿qué papel desempeñaría esa cuarta instancia?
Como hemos realizado y declarado en un diccionario anteriormente, usamos los idcentificadores de los camiones (Ejemplo: 'CAM-02') como clave de los mensajes que enviamos a Kafka. Esto es importante porque Kafka usa esa clave para determinar a qué particion debe enviar el mensaje, de esta manera todas las lecturas de un mismo vehículo terminan en la misma partición.

Por ejemplo -> CAM-01 - Particion 0
               CAM-02 - Particion 1
               CAM-03 - Particion 2

Kafka garantiza el orden de los mensajes dentro de una misma partición, pero no garantiza el orden global entre particiones. Si eliminaramos el paramtro _key_ perderiamos la garantia de que todos los mensajes de un mismo camion se envien a la misma particion y las lecturas de un mismo vehículo podrían acabar distribuidas entre diferentes particiones.

Por otro lado sabemos que en Kafka un consumer group reparte las particiones disponibles entre sus consumidores. Una misma partición no puede estar asignada a dos consumidores del mismo grupo. Por lo que si intentamos conectar esa cuarta instancia al grupo de _grupo-alertas-frio_ no habría una cuarta partición disponible para asignarle. Por tanto, uno de los consumidores se tendría que quedar sin particiones asignadas y permanecería conectado al grupo, pero sin procesar mensajes de ese Topic.

La cuarta instancia no aumentaría la capacidad de procesamiento. Para aprovechar los cuatro consumidores simultaneamente tendríamos que aumentar el número de particiones del Topic como mínimo a cuatro.

### Puente hacia Apache Spark: Si en la siguiente práctica levantamos un contenedor de Apache Spark Structured Streaming en la misma red Docker para leer telemetria-frio y volcarlo en formato Parquet sobre HDFS, ¿qué cambio exacto habría que aplicar en KAFKA_ADVERTISED_LISTENERS del docker-compose.yml para que coexistan el acceso local (localhost:9092) y el interno (kafka:9092)?
El cambio exacto que habría que hacer para configurar dos listeners, tanto uno para el acceso desde nuestro ordenador y otro para los contenedores Docker es el siguientes:

__KAFKA_ADVERTISED_LISTENERS: INTERNAL://kafka:9092,EXTERNAL://localhost:9092__

y para que funciones tenemos que acompañarlo con esta configuración también:

__KAFKA_LISTENERS: INTERNAL://0.0.0.0:9092,EXTERNAL://0.0.0.0:9093__

__KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT__

__KAFKA_INTER_BROKER_LISTENER_NAME: INTERNAL__

__ports:__
  - __"9092:9093"__

De esta manera Kafka dispone de dos listeners, uno que es _localhost:9092_ que permite mantener la conexion desde nuestra máquina anfitriona, y otro que es _kafka:9092_ que permite la comunicación entre contenedores de la misma red Docker. Así Apache Spark Structured Streaming podrá consumir los mensajes del topic 'telemetria-frio' sin modificar el acceso local usado por nuestro productor y consumidor de Python.

---

## 12. Referencias bibliográficas

[1] Apache Software Foundation, “Apache Kafka Documentation,” Apache Kafka. [En línea]. Disponible en: https://kafka.apache.org/documentation/

[2] Apache Software Foundation, “HDFS Architecture Guide,” Apache Hadoop Documentation. [En línea]. Disponible en: https://hadoop.apache.org/docs/stable/hadoop-project-dist/hadoop-hdfs/HdfsDesign.html

[3] Apache Software Foundation, “Structured Streaming Programming Guide,” Apache Spark Documentation. [En línea]. Disponible en: https://spark.apache.org/docs/latest/straming/index.html

[4] Apache Software Foundation, “Broker Configs,” Apache Kafka Documentation. [En línea]. Disponible en: https://kafka.apache.org/documentation/#brokerconfigs

---
