#########################################################################
#                                                                       #
#   CAPA DE VELOCIDAD: DETECCIÓN DE PICOS EN WIKIPEDIA                  #
#                                                                       #
#   Programa que lee de Kafka el flujo de cambios de Wikipedia con      #
#   Spark Structured Streaming y:                                       #
#     1. guarda los eventos crudos en la capa bronze del Data Lake,     #
#     2. guarda los eventos limpios en la capa silver y mide la         #
#        latencia de cada micro-lote,                                   #
#     3. cuenta los eventos por minuto separando bots y humanos,        #
#     4. detecta artículos con una ráfaga anómala de ediciones          #
#        (posible noticia de última hora o posible vandalismo).         #
#                                                                       #
#   Uso: python3 streaming_picos.py <minutos>                           #
#                                                                       #
#   Diego Alejandro Gutiérrez Rios                                      #
#                                                                       #
#   Martes 1 de diciembre del 2026                                      #
#                                                                       #
#########################################################################

import os                                   # Rutas de carpetas
import sys                                  # Argumentos del programa
import json                                 # Para guardar el progreso de cada consulta
import time                                 # Para controlar cuánto tiempo corre
import pyspark                              # Para saber la versión y pedir el conector de Kafka correcto
from pyspark.sql import SparkSession        # Punto de entrada de Spark
from pyspark.sql import functions as F      # Funciones de columnas
from pyspark.sql import types as T          # Tipos de dato para el esquema

# ------------------------- Parámetros -------------------------
SERVIDOR_KAFKA = "localhost:9092"       # Broker de Kafka
TOPIC = "wiki_cambios"                  # Topic de entrada
CARPETA_BASE = os.path.abspath("..")    # Carpeta del proyecto
DATALAKE = os.path.join(CARPETA_BASE, "datalake")                       # Raíz del Data Lake
CHECKPOINTS = os.path.join(CARPETA_BASE, "datalake", "_checkpoints")    # Checkpoints de Spark (tolerancia a fallos)
RESULTADOS = os.path.join(CARPETA_BASE, "resultados")                   # Métricas para la evaluación

WIKIS_ANALIZADAS = ["enwiki", "eswiki"]     # Wikipedia en inglés y en español
VENTANA = "10 minutes"                      # Tamaño de la ventana de detección
DESLIZAMIENTO = "1 minute"                  # Cada cuánto avanza la ventana
UMBRAL_EDICIONES = 5                        # Ediciones mínimas en la ventana para alertar
UMBRAL_EDITORES = 3                         # Editores distintos mínimos para alertar
UMBRAL_REVERSIONES = 0.3                    # Si 30% o más son reversiones, se marca como posible vandalismo

# ------------------------- Sesión de Spark -------------------------
spark = SparkSession.builder \
    .appName("WikipediaTiempoReal_372066") \
    .master("local[*]") \
    .config("spark.jars.packages", f"org.apache.spark:spark-sql-kafka-0-10_2.13:{pyspark.__version__}") \
    .config("spark.sql.shuffle.partitions", "4") \
    .config("spark.sql.session.timeZone", "UTC") \
    .getOrCreate()          # Sesión local con el conector de Kafka

spark.sparkContext.setLogLevel("WARN")      # Menos mensajes en pantalla
print("¡Bienvenido! Spark", spark.version, "listo para leer de Kafka.")

# ------------------------- Esquema del evento -------------------------
esquemaEvento = T.StructType([
    T.StructField("meta", T.StructType([T.StructField("dt", T.StringType()),       # Fecha y hora del evento (UTC)
                                        T.StructField("id", T.StringType())])),    # Identificador único del evento
    T.StructField("type", T.StringType()),          # edit, new, log o categorize
    T.StructField("namespace", T.IntegerType()),    # 0 = artículos
    T.StructField("title", T.StringType()),         # Título de la página
    T.StructField("user", T.StringType()),          # Usuario que hizo el cambio
    T.StructField("bot", T.BooleanType()),          # ¿Lo hizo un bot registrado?
    T.StructField("minor", T.BooleanType()),        # ¿Edición menor?
    T.StructField("length", T.StructType([T.StructField("old", T.LongType()),     # Tamaño anterior
                                          T.StructField("new", T.LongType())])),  # Tamaño nuevo
    T.StructField("wiki", T.StringType()),          # Wiki de origen (enwiki, eswiki, ...)
    T.StructField("comment", T.StringType())        # Comentario de la edición
])

# ------------------------- Lectura de Kafka -------------------------
crudo = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", SERVIDOR_KAFKA) \
    .option("subscribe", TOPIC) \
    .option("startingOffsets", "earliest") \
    .load()         # Flujo continuo de mensajes de Kafka

# ------------------------- 1. Capa bronze: eventos crudos -------------------------
bronze = crudo.select(F.col("key").cast("string").alias("wiki_llave"),     # Llave del mensaje
                      F.col("value").cast("string").alias("json"),         # Evento completo tal como llegó
                      F.col("partition"),                                  # Partición de Kafka
                      F.col("offset"),                                     # Posición en la partición
                      F.col("timestamp").alias("kafka_ts"))                # Hora en que Kafka lo recibió

consultaBronze = bronze.writeStream \
    .format("parquet") \
    .option("path", os.path.join(DATALAKE, "bronze", "wiki_cambios")) \
    .option("checkpointLocation", os.path.join(CHECKPOINTS, "bronze")) \
    .trigger(processingTime="30 seconds") \
    .queryName("bronze") \
    .start()        # Escritura continua en Parquet cada 30 segundos

# ------------------------- 2. Capa silver: eventos limpios -------------------------
eventos = crudo.select(F.from_json(F.col("value").cast("string"), esquemaEvento).alias("e"),
                       F.col("timestamp").alias("kafka_ts")) \
    .select(F.to_timestamp(F.col("e.meta.dt")).alias("evento_ts"),     # Hora del evento en Wikipedia
            F.col("kafka_ts"),                                         # Hora de llegada a Kafka
            F.col("e.meta.id").alias("evento_id"),
            F.col("e.type").alias("tipo"),
            F.col("e.namespace").alias("namespace"),
            F.col("e.title").alias("titulo"),
            F.col("e.user").alias("usuario"),
            F.col("e.bot").alias("es_bot"),
            F.col("e.minor").alias("es_menor"),
            F.col("e.wiki").alias("wiki"),
            (F.col("e.length.new") - F.col("e.length.old")).alias("cambio_bytes"),
            F.col("e.comment").alias("comentario")) \
    .filter(F.col("evento_ts").isNotNull()) \
    .withColumn("es_reversion", F.lower(F.coalesce(F.col("comentario"), F.lit("")))
                .rlike("revert|undid|undo|rv |reverted|deshecha|revertid|reversión"))    # ¿El comentario indica una reversión?


def procesarSilver(lote, idLote):      # Función que se ejecuta en cada micro-lote de la capa silver

    lote = lote.withColumn("procesado_ts", F.current_timestamp())      # Hora en que Spark procesó el lote
    lote.write.mode("append").parquet(os.path.join(DATALAKE, "silver", "eventos"))     # Guardado en silver

    latencia = lote.select(
        (F.col("procesado_ts").cast("double") - F.col("evento_ts").cast("double")).alias("total"),     # Wikipedia -> Spark
        (F.col("kafka_ts").cast("double") - F.col("evento_ts").cast("double")).alias("ingesta"))       # Wikipedia -> Kafka

    resumen = latencia.agg(F.count("*").alias("eventos"),
                           F.expr("percentile_approx(total, 0.5)").alias("latencia_p50"),
                           F.expr("percentile_approx(total, 0.95)").alias("latencia_p95"),
                           F.expr("percentile_approx(ingesta, 0.5)").alias("ingesta_p50")) \
        .withColumn("lote", F.lit(idLote)) \
        .withColumn("procesado_ts", F.current_timestamp())     # Una fila de métricas por lote

    resumen.write.mode("append").parquet(os.path.join(DATALAKE, "gold", "latencia"))     # Métricas de latencia


consultaSilver = eventos.writeStream \
    .foreachBatch(procesarSilver) \
    .option("checkpointLocation", os.path.join(CHECKPOINTS, "silver")) \
    .trigger(processingTime="30 seconds") \
    .queryName("silver") \
    .start()

# ------------------------- 3. Eventos por minuto (bots y humanos) -------------------------
porMinuto = eventos \
    .withWatermark("evento_ts", "2 minutes") \
    .groupBy(F.window("evento_ts", "1 minute").alias("ventana"), "es_bot", "tipo") \
    .count()        # Conteo por minuto, por tipo de evento y por si es bot

consultaMinuto = porMinuto \
    .select(F.col("ventana.start").alias("minuto"), "es_bot", "tipo", "count") \
    .writeStream \
    .format("parquet") \
    .outputMode("append") \
    .option("path", os.path.join(DATALAKE, "gold", "eventos_por_minuto")) \
    .option("checkpointLocation", os.path.join(CHECKPOINTS, "por_minuto")) \
    .trigger(processingTime="30 seconds") \
    .queryName("por_minuto") \
    .start()        # Solo escribe cada minuto cuando ya pasó la marca de agua

# ------------------------- 4. Detección de picos -------------------------
humanos = eventos.filter(F.col("wiki").isin(WIKIS_ANALIZADAS) &
                         (F.col("namespace") == 0) &
                         F.col("tipo").isin("edit", "new") &
                         (F.col("es_bot") == False))      # Ediciones humanas de artículos en inglés y español

ventanas = humanos \
    .withWatermark("evento_ts", "5 minutes") \
    .groupBy(F.window("evento_ts", VENTANA, DESLIZAMIENTO).alias("ventana"), "wiki", "titulo") \
    .agg(F.count("*").alias("ediciones"),                                  # Ediciones en la ventana
         F.approx_count_distinct("usuario").alias("editores"),             # Editores distintos (aproximado)
         F.sum(F.col("es_reversion").cast("int")).alias("reversiones"),    # Ediciones que son reversiones
         F.min("evento_ts").alias("primera_edicion"),                      # Primera edición de la ventana
         F.max("evento_ts").alias("ultima_edicion"))                       # Última edición de la ventana


def procesarVentanas(lote, idLote):     # Función que revisa en cada micro-lote las ventanas que cambiaron

    candidatas = lote.filter(F.col("ediciones") >= 2) \
        .withColumn("deteccion_ts", F.current_timestamp()) \
        .withColumn("lote", F.lit(idLote)) \
        .withColumn("es_alerta", (F.col("ediciones") >= UMBRAL_EDICIONES) & (F.col("editores") >= UMBRAL_EDITORES)) \
        .withColumn("tipo_alerta", F.when(F.col("reversiones") / F.col("ediciones") >= UMBRAL_REVERSIONES, "posible_vandalismo")
                                    .otherwise("posible_noticia")) \
        .select(F.col("ventana.start").alias("ventana_inicio"), F.col("ventana.end").alias("ventana_fin"),
                "wiki", "titulo", "ediciones", "editores", "reversiones", "primera_edicion", "ultima_edicion",
                "deteccion_ts", "lote", "es_alerta", "tipo_alerta")      # Ventanas con al menos 2 ediciones

    candidatas.write.mode("append").parquet(os.path.join(DATALAKE, "gold", "ventanas"))     # Todas las candidatas (para analizar umbrales)

    alertas = candidatas.filter(F.col("es_alerta")).collect()      # Solo las que pasan el umbral (son pocas)
    for alerta in alertas:      # Ciclo For para imprimir cada alerta en pantalla
        print(f"¡ALERTA! [{alerta['wiki']}] {alerta['titulo']}: {alerta['ediciones']} ediciones de {alerta['editores']} editores ({alerta['tipo_alerta']})")


consultaPicos = ventanas.writeStream \
    .outputMode("update") \
    .foreachBatch(procesarVentanas) \
    .option("checkpointLocation", os.path.join(CHECKPOINTS, "picos")) \
    .trigger(processingTime="30 seconds") \
    .queryName("picos") \
    .start()        # En modo update: cada lote trae las ventanas que cambiaron

# ------------------------- Monitoreo -------------------------
minutos = float(sys.argv[1]) if len(sys.argv) > 1 else 60      # Minutos que va a correr
limiteTiempo = time.time() + minutos * 60                       # Hora en la que se detiene
consultas = [consultaBronze, consultaSilver, consultaMinuto, consultaPicos]     # Todas las consultas activas

os.makedirs(RESULTADOS, exist_ok=True)
archivoProgreso = open(os.path.join(RESULTADOS, "progreso_streaming.jsonl"), "a")     # Bitácora del progreso de Spark

while time.time() < limiteTiempo:       # Ciclo While que vigila las consultas cada minuto

    time.sleep(60)      # Esperamos un minuto

    for consulta in consultas:      # Ciclo For para guardar el progreso de cada consulta
        progreso = consulta.lastProgress
        if progreso is not None:
            archivoProgreso.write(json.dumps(progreso, default=str) + "\n")      # Guardado del progreso (default=str convierte los UUID a texto)

    progresoSilver = consultaSilver.lastProgress    # Progreso de la consulta principal
    if progresoSilver is not None:
        print(f"[silver] lote {progresoSilver['batchId']}: {progresoSilver['numInputRows']} filas, "
              f"{progresoSilver['processedRowsPerSecond']:.1f} filas/s procesadas.")

    archivoProgreso.flush()

for consulta in consultas:      # Ciclo For para detener todo de forma ordenada
    consulta.stop()

archivoProgreso.close()
print("¡Listo! Se detuvieron las consultas de streaming.")
spark.stop()
