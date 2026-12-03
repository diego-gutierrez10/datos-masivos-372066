# Monitor de Wikipedia en tiempo real

Proyecto final de Datos Masivos. Diego Alejandro Gutiérrez Rios (372066), Facultad de Ciencias, UABC.

Prueba de concepto de una arquitectura Lambda que ingiere el flujo público de cambios de Wikimedia en Apache Kafka, lo procesa con Spark Structured Streaming, guarda todo en un Data Lake en Parquet y valida las alertas de picos contra las visitas reales por hora.

## Estructura

```
Proyecto Final/
├── poc/
│   ├── productor_wikipedia.py   # Flujo de Wikimedia -> Kafka (ingesta)
│   ├── streaming_picos.py       # Kafka -> Spark Structured Streaming -> Data Lake + alertas (capa de velocidad)
│   ├── batch_pageviews.py       # Visitas por hora -> Spark batch -> Data Lake (capa batch)
│   ├── evaluacion.py            # Métricas, tablas y gráficas de la evaluación
│   └── exportar_muestras.py     # Arma el paquete de datos de la entrega
├── datos_entrega/
│   ├── datalake_corrida_20261201.zip   # Capas bronze, silver y gold de la corrida (48.9 MB)
│   └── muestras/                # CSV: 5,000 eventos de silver, tablas gold y visitas de los artículos con alerta
├── datalake/                    # Data Lake en Parquet (datasets generados por la PoC)
│   ├── bronze/wiki_cambios      # JSON crudo tal como llegó de Kafka
│   ├── silver/eventos           # Eventos parseados y limpios
│   ├── gold/                    # Ventanas y alertas, latencia, eventos por minuto
│   ├── landing/pageviews        # Archivos originales de visitas (.gz)
│   └── batch/pageviews          # Visitas por artículo y hora (en/es)
├── resultados/                  # Logs, métricas (JSON/CSV) y gráficas
├── reporte/                     # Reporte técnico (LaTeX y PDF)
└── diapositivas/                # Presentación (Beamer, tema Metropolis)
```

## Requisitos

- Java 17 (`brew install openjdk@17`)
- Apache Kafka 4.4 (`brew install kafka`), en modo KRaft
- Python 3.12 con `pyspark==4.3.0`, `confluent-kafka`, `requests`, `pandas`, `matplotlib`, `scipy`
- Spark descarga solo el conector `spark-sql-kafka-0-10_2.13:4.3.0` la primera vez.

## Cómo reproducir

```bash
# 1. Levantar Kafka y crear el topic
/opt/homebrew/opt/kafka/bin/kafka-server-start /opt/homebrew/etc/kafka/server.properties
/opt/homebrew/opt/kafka/bin/kafka-topics --bootstrap-server localhost:9092 --create --topic wiki_cambios --partitions 3 --replication-factor 1

# 2. En dos terminales, desde poc/
export JAVA_HOME=/opt/homebrew/opt/openjdk@17
python3 streaming_picos.py 75        # capa de velocidad (minutos)
python3 productor_wikipedia.py 70    # ingesta (minutos)

# 3. Cuando Wikimedia publique las visitas de esas horas (entre 2.5 y 3 h después)
export JAVA_HOME=/opt/homebrew/opt/openjdk@17
python3 batch_pageviews.py 20261201 12 19    # horas del nombre del archivo (marcan el FINAL de la hora)

# 4. Evaluación (también necesita JAVA_HOME)
python3 evaluacion.py
```

## Reproducir la evaluación sin volver a correr el flujo

```bash
# Desde la carpeta del proyecto
unzip datos_entrega/datalake_corrida_20261201.zip     # Crea datalake/bronze, silver y gold
cd poc
export JAVA_HOME=/opt/homebrew/opt/openjdk@17
python3 batch_pageviews.py 20261201 12 19             # Vuelve a bajar las visitas (395 MB) para la validación
python3 evaluacion.py                                 # Usa también resultados/resumen_productor.json y progreso_streaming.jsonl
```

El .zip no trae las carpetas `_spark_metadata` del streaming, ya que guardan rutas absolutas de la Mac donde se corrió; sin ellas Spark lee los Parquet directamente y da los mismos conteos.

## Notas

- Sin `JAVA_HOME` apuntando a Java 17, Spark falla con "Unable to locate a Java Runtime".
- El flujo trae eventos "canary" que Wikimedia usa para monitorearlo (sin wiki ni tipo). La evaluación los descarta.
- Wikimedia cierra cada conexión a los 15 minutos. El productor se reconecta solo, pero desde el presente: no retoma con `Last-Event-ID`, así que un corte largo de red pierde los eventos de ese hueco.

## Fuentes de datos

- Wikimedia EventStreams, `recentchange`: https://stream.wikimedia.org/v2/stream/recentchange
- Pageviews por hora: https://dumps.wikimedia.org/other/pageviews/

Los dos son públicos. Los scripts se identifican con un User-Agent descriptivo, como pide la política de Wikimedia.
