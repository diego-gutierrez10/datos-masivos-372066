#########################################################################
#                                                                       #
#   PRODUCTOR: WIKIPEDIA EN TIEMPO REAL -> APACHE KAFKA                 #
#                                                                       #
#   Programa que se conecta al flujo público de cambios recientes de    #
#   Wikimedia (EventStreams) y publica cada evento, tal como llega,     #
#   en el topic "wiki_cambios" de Kafka. Es la capa de ingesta de la    #
#   prueba de concepto.                                                 #
#                                                                       #
#   Uso: python3 productor_wikipedia.py <minutos>                       #
#                                                                       #
#   Diego Alejandro Gutiérrez Rios                                      #
#                                                                       #
#   Martes 1 de diciembre del 2026                                      #
#                                                                       #
#########################################################################

import sys                                  # Para leer los minutos que se pasan al correr el programa
import json                                 # Para leer cada evento en formato JSON
import time                                 # Para medir el tiempo y la velocidad
import requests                             # Para conectarnos al flujo de Wikimedia
from confluent_kafka import Producer        # Cliente de Kafka para publicar eventos


URL_FLUJO = "https://stream.wikimedia.org/v2/stream/recentchange"      # Flujo de cambios recientes de todas las wikis
TOPIC = "wiki_cambios"                                                  # Topic de Kafka donde se publica
SERVIDOR_KAFKA = "localhost:9092"                                       # Broker de Kafka local

# La política de Wikimedia pide identificar al cliente con un User-Agent descriptivo
CABECERAS = {"User-Agent": "UABC-DatosMasivos-ProyectoFinal/1.0 (proyecto escolar; Universidad Autonoma de Baja California) python-requests",
             "Accept": "text/event-stream"}


def reporteEntrega(error, mensaje):     # Función que Kafka llama cuando confirma (o no) cada mensaje

    if error is not None:
        print("¡Error al publicar en Kafka!", error)     # Aviso de error


def main():

    minutos = float(sys.argv[1]) if len(sys.argv) > 1 else 60      # Minutos que va a correr el productor
    limiteTiempo = time.time() + minutos * 60                       # Hora en la que se detiene

    productor = Producer({"bootstrap.servers": SERVIDOR_KAFKA,     # Conexión al broker
                          "linger.ms": 50,                          # Junta mensajes hasta 50 ms para mandarlos en lote
                          "compression.type": "lz4"})               # Comprime los lotes

    print(f"¡Bienvenido! Publicando el flujo de Wikipedia en Kafka durante {minutos:.0f} minutos...")

    eventosPublicados = 0           # Contador de eventos enviados a Kafka
    bytesPublicados = 0             # Contador de bytes enviados
    inicio = time.time()            # Inicio del cronómetro
    ultimoReporte = inicio          # Último momento en que imprimimos el avance

    while time.time() < limiteTiempo:       # Ciclo While para reconectarnos si el flujo se corta

        try:
            respuesta = requests.get(URL_FLUJO, headers=CABECERAS, stream=True, timeout=60)     # Conexión al flujo

            for linea in respuesta.iter_lines(decode_unicode=True):     # Ciclo For que recibe línea por línea

                if time.time() >= limiteTiempo:     # Si ya se acabó el tiempo, salimos
                    break

                if not linea or not linea.startswith("data:"):      # Solo nos interesan las líneas con datos
                    continue

                datos = linea[5:].strip()           # Quitamos el prefijo "data:"

                try:
                    evento = json.loads(datos)      # Validamos que sea un JSON completo
                except json.JSONDecodeError:
                    continue                        # Si viene cortado, lo saltamos

                llave = evento.get("wiki", "desconocida")     # La wiki es la llave: así los eventos de una wiki caen en la misma partición

                productor.produce(TOPIC, key=llave, value=datos, callback=reporteEntrega)     # Publicación en Kafka
                productor.poll(0)                   # Procesa las confirmaciones pendientes

                eventosPublicados = eventosPublicados + 1           # Un evento más
                bytesPublicados = bytesPublicados + len(datos)      # Bytes de este evento

                if time.time() - ultimoReporte >= 60:       # Cada minuto imprimimos el avance
                    transcurrido = time.time() - inicio
                    print(f"{transcurrido / 60:.0f} min: {eventosPublicados:,} eventos ({eventosPublicados / transcurrido:.1f} por segundo), {bytesPublicados / 1024**2:.1f} MB.")
                    ultimoReporte = time.time()

        except requests.exceptions.RequestException as error:      # Si se cae la conexión, esperamos y reintentamos
            print("Se cortó la conexión, reintentando en 5 segundos:", error)
            time.sleep(5)

    productor.flush()       # Esperamos a que Kafka confirme todo lo pendiente

    duracion = time.time() - inicio     # Duración total
    print()
    print(f"¡Listo! Se publicaron {eventosPublicados:,} eventos en {duracion / 60:.1f} minutos.")
    print(f"Velocidad promedio: {eventosPublicados / duracion:.1f} eventos por segundo.")
    print(f"Volumen publicado: {bytesPublicados / 1024**2:.1f} MB de JSON.")

    resumen = {"eventos": eventosPublicados, "segundos": duracion, "bytes": bytesPublicados}     # Resumen para la evaluación
    with open("../resultados/resumen_productor.json", "w") as archivo:
        json.dump(resumen, archivo, indent=2)


main()
