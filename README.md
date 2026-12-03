# Datos Masivos: Examen Especial por Competencias

Diego Alejandro Gutiérrez Rios (372066), Licenciatura en Ciencia de Datos, Facultad de Ciencias, UABC Ensenada.
Profesor: Dr. Raúl Casillas. Diciembre del 2026.

Este repositorio junta los tres talleres y el proyecto final del examen, con su código, sus reportes en LaTeX y PDF, y los datos que se usaron.

## Contenido

| Carpeta | Qué es | Documento principal |
|---|---|---|
| `Taller 3/` | Diseño de una solución de Datos Masivos para detectar lavado de dinero en un banco | `main.pdf` |
| `Taller 4/` | Procesamiento y análisis de los viajes de Uber y Lyft en Nueva York (enero a marzo 2025) | `Memoria_Practica1_372066.pdf` |
| `Taller 6/` | Implementación con Apache Spark sobre los viajes de taxis amarillos de Nueva York | `Reporte_Practica3_372066.pdf` |
| `Proyecto Final/` | Monitor de Wikipedia en tiempo real: Kafka, Spark Structured Streaming y un Data Lake en Parquet | `reporte/reporte_proyecto_final.pdf` y `diapositivas/presentacion.pdf` |

El proyecto final tiene su propio README con los pasos para reproducirlo: [Proyecto Final/README.md](Proyecto%20Final/README.md).

## Datos

GitHub no acepta archivos de más de 100 MB dentro del repositorio, por lo que los datos pesados van como archivos del [Release v1.0](https://github.com/diego-gutierrez10/datos-masivos-372066/releases/tag/v1.0):

| Archivo | Tamaño | Dónde va |
|---|---|---|
| `fhvhv_tripdata_2025-01.parquet` | 468 MB | `Taller 4/datos/` |
| `fhvhv_tripdata_2025-02.parquet` | 440 MB | `Taller 4/datos/` |
| `fhvhv_tripdata_2025-03.parquet` | 479 MB | `Taller 4/datos/` |
| `datalake_completo_20261201.zip` | 684 MB | Se descomprime dentro de `Proyecto Final/` |
| `Taller3_DisenoSolucion_372066.zip`, `Taller4_UberLyft_372066.zip`, `Taller6_Spark_372066.zip`, `ProyectoFinal_WikipediaTiempoReal_372066.zip` | 52 MB en total | Los paquetes de entrega de cada trabajo |

El zip del Data Lake trae todas las capas de la corrida del 1 de diciembre: `landing` (los 8 archivos de visitas por hora tal como los publica Wikimedia), `batch`, `bronze`, `silver` y `gold`. No trae los checkpoints de Spark ni las carpetas `_spark_metadata`, ya que guardan rutas absolutas de la Mac donde se corrió; sin ellas Spark lee los Parquet directamente y da los mismos conteos.

Para el Taller 4, desde la carpeta del repositorio:

```bash
mkdir -p "Taller 4/datos"
gh release download v1.0 --repo diego-gutierrez10/datos-masivos-372066 --pattern "fhvhv_*" --dir "Taller 4/datos"
```

Para el proyecto final:

```bash
gh release download v1.0 --repo diego-gutierrez10/datos-masivos-372066 --pattern "datalake_completo_*" --dir "Proyecto Final"
cd "Proyecto Final" && unzip datalake_completo_20261201.zip
```

Con eso ya se puede correr `poc/evaluacion.py` sin volver a bajar las visitas. El Taller 6 no necesita descarga aparte, ya que el notebook baja el Parquet de enero 2025 de la TLC por su cuenta.

## Fuentes de datos

- NYC Taxi and Limousine Commission, TLC Trip Record Data: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Wikimedia EventStreams, `recentchange`: https://stream.wikimedia.org/v2/stream/recentchange
- Wikimedia pageviews por hora: https://dumps.wikimedia.org/other/pageviews/

Diego A. Gutiérrez - 372066
