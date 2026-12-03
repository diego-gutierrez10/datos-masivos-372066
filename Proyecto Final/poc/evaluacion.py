#########################################################################
#                                                                       #
#   EVALUACIÓN DE LA PRUEBA DE CONCEPTO                                 #
#                                                                       #
#   Programa que lee el Data Lake y calcula las métricas de la          #
#   evaluación: rendimiento, latencia, volumen, bots, alertas,          #
#   sensibilidad a los umbrales y validación de las alertas contra      #
#   las visitas reales de Wikipedia. Genera las tablas y gráficas       #
#   del reporte.                                                        #
#                                                                       #
#   Diego Alejandro Gutiérrez Rios                                      #
#                                                                       #
#   Martes 1 de diciembre del 2026                                      #
#                                                                       #
#########################################################################

import os                                   # Rutas y tamaños
import json                                 # Para leer y guardar resúmenes
import numpy as np                          # Cálculos numéricos
import pandas as pd                         # Tablas pequeñas y gráficas
import matplotlib                           # Gráficas
matplotlib.use("Agg")                       # Sin ventana, solo archivos
import matplotlib.pyplot as plt             # Gráficas
from pyspark.sql import SparkSession        # Spark para las tablas grandes
from pyspark.sql import functions as F      # Funciones de columnas

CARPETA_BASE = os.path.abspath("..")                        # Carpeta del proyecto
DATALAKE = os.path.join(CARPETA_BASE, "datalake")           # Data Lake
RESULTADOS = os.path.join(CARPETA_BASE, "resultados")       # Salidas de la evaluación
SEMILLA = 372066                                            # Semilla para el grupo de control
TAMANO_CONTROL = 400                                        # Artículos en el grupo de control
HORAS_BASE = 6                                              # Horas anteriores para la línea base de visitas

resumen = {}        # Diccionario con todos los números de la evaluación


def tamanoCarpeta(ruta):        # Función que suma el tamaño de una carpeta en MB

    total = 0
    for carpeta, subcarpetas, archivos in os.walk(ruta):        # Ciclo For que recorre la carpeta
        for archivo in archivos:
            total = total + os.path.getsize(os.path.join(carpeta, archivo))

    return total / 1024**2      # Retorno en MB


spark = SparkSession.builder.appName("Evaluacion_372066").master("local[*]") \
    .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "8").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# ------------------------- 1. Ingesta y volumen -------------------------
productor = json.load(open(os.path.join(RESULTADOS, "resumen_productor.json")))      # Resumen del productor
resumen["eventos_publicados"] = productor["eventos"]
resumen["minutos_corrida"] = productor["segundos"] / 60
resumen["eventos_por_segundo"] = productor["eventos"] / productor["segundos"]
resumen["mb_json_por_hora"] = productor["bytes"] / 1024**2 / (productor["segundos"] / 3600)

capas = {"bronze": "bronze/wiki_cambios", "silver": "silver/eventos", "gold_ventanas": "gold/ventanas",
         "gold_latencia": "gold/latencia", "gold_por_minuto": "gold/eventos_por_minuto",
         "landing_pageviews": "landing/pageviews", "batch_pageviews": "batch/pageviews"}     # Capas del Data Lake
resumen["mb_por_capa"] = {nombre: round(tamanoCarpeta(os.path.join(DATALAKE, ruta)), 1) for nombre, ruta in capas.items()}

silverCompleto = spark.read.parquet(os.path.join(DATALAKE, "silver", "eventos"))     # Eventos limpios
resumen["eventos_en_silver"] = silverCompleto.count()
# Wikimedia manda eventos "canary" (sin wiki ni tipo) cada hora para monitorear el flujo; no son ediciones
resumen["eventos_canary_descartados"] = silverCompleto.filter(F.col("tipo").isNull()).count()
silver = silverCompleto.filter(F.col("tipo").isNotNull()).cache()     # Solo eventos reales
resumen["eventos_en_bronze"] = spark.read.parquet(os.path.join(DATALAKE, "bronze", "wiki_cambios")).count()
resumen["eventos_unicos_silver"] = silver.select("evento_id").distinct().count()

# ------------------------- 2. Rendimiento de Spark -------------------------
progresos = [json.loads(l) for l in open(os.path.join(RESULTADOS, "progreso_streaming.jsonl"))]     # Bitácora de Spark
dfProgreso = pd.DataFrame([{"consulta": p.get("name"), "filas": p.get("numInputRows"),
                            "procesadas_por_s": p.get("processedRowsPerSecond"),
                            "duracion_ms": p.get("durationMs", {}).get("triggerExecution")} for p in progresos])
silverProgreso = dfProgreso[dfProgreso["consulta"] == "silver"]
resumen["spark_filas_por_s_procesadas_mediana"] = float(silverProgreso["procesadas_por_s"].median())
resumen["spark_duracion_lote_ms_mediana"] = float(silverProgreso["duracion_ms"].median())
resumen["spark_duracion_lote_ms_por_consulta"] = dfProgreso.groupby("consulta")["duracion_ms"].median().round(0).to_dict()

# ------------------------- 3. Latencia -------------------------
latencia = pd.read_parquet(os.path.join(DATALAKE, "gold", "latencia")).sort_values("procesado_ts")
latencia = latencia[latencia["eventos"] > 0]
latenciaEstable = latencia.iloc[2:]     # Quitamos los 2 primeros lotes (arranque de Spark)
resumen["latencia_p50_mediana_s"] = float(latenciaEstable["latencia_p50"].median())
resumen["latencia_p95_mediana_s"] = float(latenciaEstable["latencia_p95"].median())
resumen["latencia_p95_max_s"] = float(latenciaEstable["latencia_p95"].max())
resumen["ingesta_p50_mediana_s"] = float(latenciaEstable["ingesta_p50"].median())
resumen["lotes"] = int(len(latencia))

fig, ax = plt.subplots(figsize=(9, 4))      # Figura de latencia por lote
ax.plot(latenciaEstable["procesado_ts"], latenciaEstable["latencia_p50"], marker=".", label="Mediana (p50)")
ax.plot(latenciaEstable["procesado_ts"], latenciaEstable["latencia_p95"], marker=".", label="Percentil 95")
ax.set_title("Latencia de punta a punta por micro-lote (Wikipedia → Kafka → Spark)")
ax.set_ylabel("Segundos")
ax.set_xlabel("Hora del lote (UTC)")
ax.legend()
plt.tight_layout()
plt.savefig(os.path.join(RESULTADOS, "fig_latencia.png"), dpi=150)
plt.close()

# ------------------------- 4. Bots y humanos -------------------------
total = silver.count()      # Eventos reales (sin canary)
resumen["eventos_reales"] = total
eventosBot = silver.filter(F.col("es_bot") == True).count()
resumen["porcentaje_bots"] = eventosBot / total * 100
resumen["porcentaje_bots_por_tipo"] = {r["tipo"]: round(r["pct"], 1) for r in
    silver.groupBy("tipo").agg((F.avg(F.col("es_bot").cast("int")) * 100).alias("pct"), F.count("*").alias("n")).collect()}
resumen["eventos_por_tipo"] = {r["tipo"]: r["count"] for r in silver.groupBy("tipo").count().collect()}

porWiki = silver.groupBy("wiki").agg(F.count("*").alias("eventos"),
                                    (F.avg(F.col("es_bot").cast("int")) * 100).alias("pct_bots")) \
    .orderBy(F.desc("eventos")).limit(8).toPandas()
porWiki.to_csv(os.path.join(RESULTADOS, "tabla_wikis.csv"), index=False)
resumen["top_wikis"] = porWiki.round(1).to_dict(orient="records")

# Cuentas no marcadas como bot pero con ritmo de bot (20 o más eventos en un mismo minuto)
porUsuarioMinuto = silver.filter(F.col("es_bot") == False) \
    .groupBy("usuario", F.date_trunc("minute", "evento_ts").alias("minuto")).count()
sospechosos = porUsuarioMinuto.filter(F.col("count") >= 20).select("usuario").distinct()
eventosSospechosos = silver.filter(F.col("es_bot") == False).join(sospechosos, "usuario").count()
resumen["cuentas_ritmo_bot_no_marcadas"] = sospechosos.count()
resumen["pct_eventos_humanos_de_cuentas_ritmo_bot"] = eventosSospechosos / (total - eventosBot) * 100
resumen["cuentas_nombre_bot_no_marcadas"] = silver.filter((F.col("es_bot") == False) &
                                                          F.lower("usuario").rlike("bot$")).select("usuario").distinct().count()

minuto = silver.groupBy(F.date_trunc("minute", "evento_ts").alias("minuto"), "es_bot").count().toPandas()
tablaMinuto = minuto.pivot(index="minuto", columns="es_bot", values="count").fillna(0).sort_index()
tablaMinuto = tablaMinuto.iloc[1:-1]        # Quitamos el primer y último minuto (incompletos)
fig, ax = plt.subplots(figsize=(9, 4))
ax.stackplot(tablaMinuto.index, tablaMinuto.get(False, 0), tablaMinuto.get(True, 0),
             labels=["Humanos", "Bots registrados"], colors=["#3b6ea8", "#c0504d"])
ax.set_title("Eventos por minuto en todas las wikis")
ax.set_ylabel("Eventos por minuto")
ax.set_xlabel("Hora (UTC)")
ax.legend(loc="upper left")
plt.tight_layout()
plt.savefig(os.path.join(RESULTADOS, "fig_eventos_minuto.png"), dpi=150)
plt.close()

# ------------------------- 5. Alertas -------------------------
ventanas = pd.read_parquet(os.path.join(DATALAKE, "gold", "ventanas"))     # Todas las ventanas candidatas
alertasVentanas = ventanas[ventanas["es_alerta"]].copy()
alertasVentanas["retraso_s"] = (alertasVentanas["deteccion_ts"] - alertasVentanas["ultima_edicion"]).dt.total_seconds()

primera = alertasVentanas.sort_values("deteccion_ts").groupby(["wiki", "titulo"]).first().reset_index()     # Primera detección de cada artículo
maximo = alertasVentanas.groupby(["wiki", "titulo"]).agg(ediciones_max=("ediciones", "max"), editores_max=("editores", "max"),
                                                       reversiones_max=("reversiones", "max")).reset_index()
alertas = primera.merge(maximo, on=["wiki", "titulo"])
alertas["tipo_final"] = np.where(alertas["reversiones_max"] / alertas["ediciones_max"] >= 0.3, "posible_vandalismo", "posible_noticia")
alertas = alertas.sort_values("ediciones_max", ascending=False)
alertas[["wiki", "titulo", "ediciones_max", "editores_max", "reversiones_max", "tipo_final", "deteccion_ts", "retraso_s"]] \
    .to_csv(os.path.join(RESULTADOS, "tabla_alertas.csv"), index=False)

resumen["alertas_articulos"] = int(len(alertas))
resumen["alertas_por_wiki"] = alertas["wiki"].value_counts().to_dict()
resumen["alertas_por_tipo"] = alertas["tipo_final"].value_counts().to_dict()
resumen["retraso_deteccion_mediana_s"] = float(alertas["retraso_s"].median()) if len(alertas) else None
resumen["retraso_deteccion_p95_s"] = float(alertas["retraso_s"].quantile(0.95)) if len(alertas) else None

# ------------------------- 6. Sensibilidad a los umbrales -------------------------
filasUmbral = []
for minEdiciones in [3, 4, 5, 6, 8, 10]:        # Ciclo For sobre umbrales de ediciones
    for minEditores in [2, 3, 4]:               # Ciclo For sobre umbrales de editores
        cumple = ventanas[(ventanas["ediciones"] >= minEdiciones) & (ventanas["editores"] >= minEditores)]
        filasUmbral.append({"ediciones": minEdiciones, "editores": minEditores,
                            "articulos": cumple[["wiki", "titulo"]].drop_duplicates().shape[0]})
tablaUmbral = pd.DataFrame(filasUmbral)
tablaUmbral.to_csv(os.path.join(RESULTADOS, "tabla_umbrales.csv"), index=False)

fig, ax = plt.subplots(figsize=(7, 4))
for minEditores in [2, 3, 4]:
    sub = tablaUmbral[tablaUmbral["editores"] == minEditores]
    ax.plot(sub["ediciones"], sub["articulos"], marker="o", label=f"≥ {minEditores} editores")
ax.set_yscale("log")
ax.set_title("Artículos con alerta según el umbral (ventanas de 10 min)")
ax.set_xlabel("Ediciones mínimas en la ventana")
ax.set_ylabel("Artículos con alerta (escala log)")
ax.legend()
plt.tight_layout()
plt.savefig(os.path.join(RESULTADOS, "fig_umbrales.png"), dpi=150)
plt.close()

# ------------------------- 7. Validación contra visitas reales -------------------------
rutaVisitas = os.path.join(DATALAKE, "batch", "pageviews")
if os.path.exists(rutaVisitas):

    visitas = spark.read.parquet(rutaVisitas)       # Visitas por artículo y hora (capa batch)
    horasDisponibles = sorted(r["hora_inicio"] for r in visitas.select("hora_inicio").distinct().collect())
    resumen["horas_visitas_disponibles"] = horasDisponibles

    humanos = silver.filter(F.col("wiki").isin("enwiki", "eswiki") & (F.col("namespace") == 0) &
                            F.col("tipo").isin("edit", "new") & (F.col("es_bot") == False))
    edicionesArticulo = humanos.groupBy("wiki", "titulo").agg(F.count("*").alias("ediciones_total"),
                                                              F.min("evento_ts").alias("primera_ts")).toPandas()

    alertasEval = alertas[["wiki", "titulo", "deteccion_ts"]].copy()
    alertasEval["hora"] = alertasEval["deteccion_ts"].dt.hour
    alertasEval["grupo"] = "Alerta"

    tituloAlerta = set(zip(alertas["wiki"], alertas["titulo"]))
    sinAlerta = pd.Series([(w, t) not in tituloAlerta for w, t in zip(edicionesArticulo["wiki"], edicionesArticulo["titulo"])],
                          index=edicionesArticulo.index)       # Pandas 3 pide una Series (no una lista) para combinar con &
    candidatosControl = edicionesArticulo[(edicionesArticulo["ediciones_total"] <= 2) & sinAlerta]     # Artículos tranquilos y sin alerta
    control = candidatosControl.sample(n=min(TAMANO_CONTROL, len(candidatosControl)), random_state=SEMILLA).copy()
    control["hora"] = pd.to_datetime(control["primera_ts"]).dt.hour
    control["grupo"] = "Control (1 o 2 ediciones)"

    evaluados = pd.concat([alertasEval[["wiki", "titulo", "hora", "grupo"]], control[["wiki", "titulo", "hora", "grupo"]]])
    evaluados = evaluados[evaluados["hora"].isin(horasDisponibles)]     # Solo horas con visitas publicadas

    dfEvaluados = spark.createDataFrame(evaluados)
    unidos = dfEvaluados.join(visitas, ["wiki", "titulo"], "left")      # Visitas de cada artículo en todas las horas
    tablaVisitas = unidos.select("wiki", "titulo", "grupo", "hora", "hora_inicio", "visitas").toPandas()

    filas = []
    for (wiki, titulo, grupo, hora), sub in tablaVisitas.groupby(["wiki", "titulo", "grupo", "hora"]):     # Ciclo For por artículo evaluado
        visitasHora = sub.loc[sub["hora_inicio"] == hora, "visitas"].sum()                                      # Visitas en la hora de la alerta
        base = sub[(sub["hora_inicio"] >= hora - HORAS_BASE) & (sub["hora_inicio"] < hora)]                      # Horas anteriores
        promedioBase = base["visitas"].sum() / HORAS_BASE                                                       # Horas sin visitas cuentan como 0
        filas.append({"wiki": wiki, "titulo": titulo, "grupo": grupo, "visitas_hora": visitasHora,
                      "promedio_base": promedioBase, "razon": (visitasHora + 1) / (promedioBase + 1)})
    validacion = pd.DataFrame(filas)
    validacion.to_csv(os.path.join(RESULTADOS, "tabla_validacion.csv"), index=False)

    for grupo, sub in validacion.groupby("grupo"):      # Ciclo For con el resumen de cada grupo
        resumen[f"validacion_{grupo}"] = {"articulos": int(len(sub)),
                                          "razon_mediana": round(float(sub["razon"].median()), 2),
                                          "pct_razon_mayor_2": round(float((sub["razon"] >= 2).mean() * 100), 1),
                                          "pct_razon_mayor_10": round(float((sub["razon"] >= 10).mean() * 100), 1),
                                          "pct_base_cero": round(float((sub["promedio_base"] == 0).mean() * 100), 1),
                                          "visitas_hora_mediana": float(sub["visitas_hora"].median())}

    # ¿La etiqueta de la alerta (noticia o vandalismo) coincide con lo que pasó con las visitas?
    validacionAlertas = validacion[validacion["grupo"] == "Alerta"].merge(alertas[["wiki", "titulo", "tipo_final"]], on=["wiki", "titulo"])
    for tipo, sub in validacionAlertas.groupby("tipo_final"):       # Ciclo For por tipo de alerta
        resumen[f"validacion_tipo_{tipo}"] = {"articulos": int(len(sub)),
                                              "razon_mediana": round(float(sub["razon"].median()), 2),
                                              "articulos_razon_mayor_10": int((sub["razon"] >= 10).sum())}

    try:
        from scipy.stats import mannwhitneyu        # Prueba no paramétrica entre los dos grupos
        a = validacion[validacion["grupo"] == "Alerta"]["razon"]
        c = validacion[validacion["grupo"] != "Alerta"]["razon"]
        resumen["mann_whitney_p"] = float(mannwhitneyu(a, c, alternative="greater").pvalue)
    except Exception as error:
        resumen["mann_whitney_p"] = f"no calculado: {error}"

    fig, ax = plt.subplots(figsize=(7, 4.5))
    datosCaja = [validacion[validacion["grupo"] == g]["razon"] for g in ["Alerta", "Control (1 o 2 ediciones)"]]
    ax.boxplot(datosCaja, showfliers=False)
    ax.set_xticks([1, 2])
    ax.set_xticklabels(["Artículos con alerta", "Control (1 o 2 ediciones)"])
    ax.axhline(1, color="gray", linestyle="--", linewidth=1)
    ax.set_yscale("log")
    ax.set_yticks([0.25, 0.5, 1, 2, 4, 8, 16])                  # Marcas legibles en la escala logarítmica
    ax.set_yticklabels(["0.25", "0.5", "1", "2", "4", "8", "16"])
    ax.set_ylabel("Visitas en la hora / promedio de 6 h previas (log)")
    ax.set_title("Validación: ¿subió la atención real?")
    plt.tight_layout()
    plt.savefig(os.path.join(RESULTADOS, "fig_validacion.png"), dpi=150)
    plt.close()
else:
    print("Todavía no hay visitas en la capa batch; se omite la validación.")

with open(os.path.join(RESULTADOS, "resumen_evaluacion.json"), "w") as archivo:
    json.dump(resumen, archivo, indent=2, default=str, ensure_ascii=False)

print(json.dumps(resumen, indent=2, default=str, ensure_ascii=False))
spark.stop()
