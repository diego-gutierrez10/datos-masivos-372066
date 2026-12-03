#########################################################################
#                                                                       #
#   EXPORTACIÓN DE DATOS PARA LA ENTREGA                                #
#                                                                       #
#   Programa que arma el paquete de datos del proyecto: exporta a CSV   #
#   una muestra de la capa silver, las tablas gold completas y las      #
#   visitas por hora de los artículos con alerta, y comprime las        #
#   capas bronze, silver y gold del Data Lake en un .zip para poder     #
#   volver a correr la evaluación.                                      #
#                                                                       #
#   Diego Alejandro Gutiérrez Rios                                      #
#                                                                       #
#   Martes 1 de diciembre del 2026                                      #
#                                                                       #
#########################################################################

import os                                   # Rutas y tamaños
import zipfile                              # Para comprimir el Data Lake
import pandas as pd                         # Lectura de Parquet y escritura de CSV

CARPETA_BASE = os.path.abspath("..")                                # Carpeta del proyecto
DATALAKE = os.path.join(CARPETA_BASE, "datalake")                   # Data Lake
RESULTADOS = os.path.join(CARPETA_BASE, "resultados")               # Salidas de la evaluación
ENTREGA = os.path.join(CARPETA_BASE, "datos_entrega")               # Carpeta del paquete de datos
MUESTRAS = os.path.join(ENTREGA, "muestras")                        # CSV para abrir en Excel
ZIP_DATALAKE = os.path.join(ENTREGA, "datalake_corrida_20261201.zip")   # Data Lake comprimido
SEMILLA = 372066                                                    # Semilla para la muestra
TAMANO_MUESTRA = 5000                                               # Eventos de silver en la muestra
CAPAS_ZIP = ["bronze", "silver", "gold"]                            # Capas que se pueden reproducir solo con la corrida

os.makedirs(MUESTRAS, exist_ok=True)        # Creamos la carpeta si no existe

print("¡Exportando las muestras en CSV!")

# ------------------------- 1. Muestra de silver -------------------------
silver = pd.read_parquet(os.path.join(DATALAKE, "silver", "eventos"))      # 141,142 eventos limpios
silver = silver[silver["tipo"].notna()]                                    # Quitamos los 4 eventos canary
muestra = silver.sample(n=TAMANO_MUESTRA, random_state=SEMILLA)            # Muestra al azar reproducible
muestra = muestra.sort_values("evento_ts")                                 # En orden de tiempo
muestra.to_csv(os.path.join(MUESTRAS, "silver_muestra_5000_eventos.csv"), index=False)
print(f"Muestra de silver: {len(muestra):,} de {len(silver):,} eventos reales.")

# ------------------------- 2. Tablas gold completas -------------------------
tablasGold = {"ventanas": "gold_ventanas.csv",                  # Ventanas de 10 min con 2 o más ediciones
              "eventos_por_minuto": "gold_eventos_por_minuto.csv",   # Conteos por minuto, tipo y bot
              "latencia": "gold_latencia.csv"}                  # Métricas por micro-lote

for carpeta, nombreCsv in tablasGold.items():       # Ciclo For que exporta cada tabla gold
    tabla = pd.read_parquet(os.path.join(DATALAKE, "gold", carpeta))       # Tabla completa (son pequeñas)
    tabla.to_csv(os.path.join(MUESTRAS, nombreCsv), index=False)
    print(f"Tabla gold {carpeta}: {len(tabla):,} filas.")

# ------------------------- 3. Visitas de los artículos con alerta -------------------------
alertas = pd.read_csv(os.path.join(RESULTADOS, "tabla_alertas.csv"))       # Los 12 artículos con alerta
visitas = pd.read_parquet(os.path.join(DATALAKE, "batch", "pageviews"),
                          filters=[("titulo", "in", list(alertas["titulo"].unique()))])    # Solo esos títulos
visitas = visitas.merge(alertas[["wiki", "titulo"]], on=["wiki", "titulo"])     # Cuidamos que coincida la wiki
visitas["hora_inicio"] = visitas["hora_inicio"].astype(int)                     # La partición viene como categoría
visitas = visitas.sort_values(["wiki", "titulo", "hora_inicio"])
visitas.to_csv(os.path.join(MUESTRAS, "batch_visitas_articulos_con_alerta.csv"), index=False)
print(f"Visitas por hora de los artículos con alerta: {len(visitas):,} filas.")

# ------------------------- 4. Data Lake comprimido -------------------------
print("¡Comprimiendo las capas bronze, silver y gold!")
with zipfile.ZipFile(ZIP_DATALAKE, "w", zipfile.ZIP_DEFLATED) as archivoZip:       # Abrimos el .zip
    for capa in CAPAS_ZIP:      # Ciclo For por cada capa
        for carpeta, subcarpetas, archivos in os.walk(os.path.join(DATALAKE, capa)):     # Recorremos la capa
            if "_spark_metadata" in carpeta:        # El registro del streaming guarda rutas absolutas de esta Mac; en otra computadora rompe la lectura
                continue
            for archivo in archivos:        # Ciclo For por cada archivo
                if archivo.startswith(".") and archivo.endswith(".crc"):     # Los .crc de Spark no hacen falta
                    continue
                ruta = os.path.join(carpeta, archivo)                                   # Ruta completa
                archivoZip.write(ruta, os.path.relpath(ruta, CARPETA_BASE))             # Dentro del zip: datalake/<capa>/...

tamanoZip = os.path.getsize(ZIP_DATALAKE) / 1024**2      # Tamaño en MB
print(f"Se guardó {os.path.basename(ZIP_DATALAKE)} ({tamanoZip:.1f} MB).")
print("¡Listo! El paquete de datos está en la carpeta datos_entrega.")
