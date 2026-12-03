#########################################################################
#                                                                       #
#   CAPA BATCH: VISITAS POR HORA A WIKIPEDIA                            #
#                                                                       #
#   Programa que descarga los archivos públicos de visitas por hora     #
#   (pageviews) de Wikimedia, los procesa con Spark y guarda en el      #
#   Data Lake las visitas por artículo y por hora de Wikipedia en       #
#   inglés y en español. Estos datos sirven como línea base para        #
#   validar los picos que detecta la capa de velocidad.                 #
#                                                                       #
#   Uso: python3 batch_pageviews.py AAAAMMDD HH_inicio HH_fin           #
#   (las horas son las del nombre del archivo, que marca el FINAL       #
#   de la hora que cubre)                                               #
#                                                                       #
#   Diego Alejandro Gutiérrez Rios                                      #
#                                                                       #
#   Martes 1 de diciembre del 2026                                      #
#                                                                       #
#########################################################################

import os                                   # Rutas y tamaños de archivos
import sys                                  # Argumentos del programa
import time                                 # Para medir tiempos
import json                                 # Para guardar el resumen
import urllib.request                       # Para descargar los archivos
from pyspark.sql import SparkSession        # Punto de entrada de Spark
from pyspark.sql import functions as F      # Funciones de columnas

CARPETA_BASE = os.path.abspath("..")                                        # Carpeta del proyecto
CRUDOS = os.path.join(CARPETA_BASE, "datalake", "landing", "pageviews")    # Zona de aterrizaje de los archivos originales
DESTINO = os.path.join(CARPETA_BASE, "datalake", "batch", "pageviews")     # Tabla procesada en Parquet
RESULTADOS = os.path.join(CARPETA_BASE, "resultados")                       # Resumen de la ejecución

# Política de Wikimedia: identificar al cliente con un User-Agent descriptivo
USER_AGENT = "UABC-DatosMasivos-ProyectoFinal/1.0 (proyecto escolar; Universidad Autonoma de Baja California) python-urllib"

DOMINIOS = {"en": "enwiki", "en.m": "enwiki", "es": "eswiki", "es.m": "eswiki"}   # Escritorio y móvil de cada Wikipedia


def descargar(fecha, hora):     # Función que descarga un archivo de visitas si no lo tenemos

    anio = fecha[0:4]           # Año
    mes = fecha[4:6]            # Mes
    nombre = f"pageviews-{fecha}-{hora:02d}0000.gz"     # Nombre del archivo
    url = f"https://dumps.wikimedia.org/other/pageviews/{anio}/{anio}-{mes}/{nombre}"
    ruta = os.path.join(CRUDOS, nombre)     # Ruta local

    if os.path.exists(ruta):        # Si ya existe, no lo bajamos otra vez
        return ruta

    peticion = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})     # Petición identificada
    try:
        with urllib.request.urlopen(peticion, timeout=300) as respuesta, open(ruta, "wb") as archivo:
            archivo.write(respuesta.read())     # Guardado del archivo
        print(f"Se descargó {nombre} ({os.path.getsize(ruta) / 1024**2:.1f} MB).")
        return ruta
    except Exception as error:      # Si todavía no se publica, avisamos y seguimos
        print(f"¡No se pudo descargar {nombre}! (puede que aún no esté publicado): {error}")
        return None


def main():

    fecha = sys.argv[1]             # Día a procesar (AAAAMMDD)
    horaInicio = int(sys.argv[2])   # Primera hora (según el nombre del archivo)
    horaFin = int(sys.argv[3])      # Última hora

    os.makedirs(CRUDOS, exist_ok=True)
    os.makedirs(RESULTADOS, exist_ok=True)

    rutas = []      # Archivos disponibles
    for hora in range(horaInicio, horaFin + 1):     # Ciclo For para descargar cada hora
        ruta = descargar(fecha, hora)
        if ruta is not None:
            rutas.append(ruta)

    bytesCrudos = sum(os.path.getsize(r) for r in rutas)     # Tamaño total comprimido
    print(f"Hay {len(rutas)} archivos con {bytesCrudos / 1024**2:.1f} MB comprimidos.")

    spark = SparkSession.builder \
        .appName("PageviewsBatch_372066") \
        .master("local[*]") \
        .config("spark.sql.shuffle.partitions", "8") \
        .config("spark.sql.session.timeZone", "UTC") \
        .getOrCreate()      # Sesión local de Spark
    spark.sparkContext.setLogLevel("WARN")

    inicio = time.time()        # Inicio del cronómetro

    lineas = spark.read.text(rutas).withColumn("archivo", F.input_file_name())     # Spark lee los .gz directamente

    columnas = F.split(F.col("value"), " ")     # Cada línea: dominio, título, visitas, tamaño
    visitas = lineas.select(columnas.getItem(0).alias("dominio"),
                            columnas.getItem(1).alias("titulo_url"),
                            columnas.getItem(2).cast("long").alias("visitas"),
                            F.regexp_extract("archivo", r"pageviews-(\d{8})-(\d{2})0000", 2).cast("int").alias("hora_fin")) \
        .filter(F.col("dominio").isin(list(DOMINIOS.keys())))      # Solo Wikipedia en inglés y español

    mapaDominios = F.create_map([F.lit(x) for par in DOMINIOS.items() for x in par])    # dominio -> wiki

    porArticulo = visitas \
        .withColumn("wiki", mapaDominios[F.col("dominio")]) \
        .withColumn("hora_inicio", (F.col("hora_fin") - 1)) \
        .withColumn("titulo", F.regexp_replace("titulo_url", "_", " ")) \
        .groupBy("wiki", "titulo", "hora_inicio") \
        .agg(F.sum("visitas").alias("visitas"))     # Suma de escritorio y móvil por artículo y hora

    porArticulo.write.mode("overwrite").partitionBy("hora_inicio").parquet(DESTINO)     # Guardado en el Data Lake

    tiempoProceso = time.time() - inicio        # Segundos de procesamiento

    resultado = spark.read.parquet(DESTINO)     # Releemos para verificar
    filas = resultado.count()
    resumenHoras = resultado.groupBy("hora_inicio", "wiki").agg(F.count("*").alias("articulos"),
                                                                F.sum("visitas").alias("visitas")).orderBy("hora_inicio", "wiki")
    resumenHoras.show(50, truncate=False)

    print(f"Se procesaron {len(rutas)} horas en {tiempoProceso:.1f} segundos: {filas:,} filas (artículo, hora) en el Data Lake.")

    resumen = {"archivos": len(rutas), "mb_comprimidos": bytesCrudos / 1024**2, "segundos": tiempoProceso, "filas": filas}
    with open(os.path.join(RESULTADOS, "resumen_batch_pageviews.json"), "w") as archivo:
        json.dump(resumen, archivo, indent=2)

    spark.stop()


main()
