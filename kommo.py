from flask import Flask, request, jsonify, render_template, session, redirect, url_for, send_from_directory
import bisect
import zlib
import hashlib
import copy
import gc
import traceback
import html
import json
import re
import secrets
import time
import threading
import queue
import atexit
import urllib.error
import urllib.request
from datetime import datetime, timedelta
from functools import wraps
import calendar
from collections import defaultdict, Counter, deque
import os
import psycopg2
from psycopg2.extras import RealDictCursor, execute_values
from pulse_config import PULSE_CONFIG, ASESORES, REMITENTES_AUTOMATICOS, CONVERSIONES, CARTERA
# Todos los colores salen de paleta.py, con el porque de cada eleccion escrito
# ahi. Se importan con alias porque en este archivo OTROS ya es una etiqueta de
# texto y ASESORES ya es la lista de personas.
import paleta
from paleta import ASESORES as PALETA_ASESORES, OTROS as COLOR_OTROS

# Nombres de embudos y etapas, bajados de la API con scripts/bajar_embudos.py.
# El webhook manda numeros (pipeline_id 7008155, status_id 74938892) y los
# nombres solo estan en la API.
#
# Se lee de un archivo y no se consulta en vivo: los embudos casi no cambian, y
# depender de la API en cada carga del dashboard agregaria una llamada de red
# al camino critico y obligaria a tener un token de larga duracion en
# produccion. Es el mismo criterio que ASESORES.
#
# Si el archivo no esta, el dashboard sigue funcionando y muestra los numeros.
def _cargar_embudos():
    ruta = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'embudos.json')
    try:
        with open(ruta, encoding='utf-8') as f:
            return json.load(f)
    except FileNotFoundError:
        print('⚠️  Sin embudos.json: los embudos se muestran por numero. '
              'Correr scripts/bajar_embudos.py <cuenta> --guardar')
        return {}
    except ValueError as e:
        print(f'⚠️  embudos.json ilegible ({e}); se muestran los numeros.')
        return {}

EMBUDOS = _cargar_embudos()

def nombre_embudo(subdomain, pipeline_id):
    if pipeline_id in (None, ''):
        return None
    emb = (EMBUDOS.get(subdomain, {}).get('embudos') or {}).get(str(pipeline_id))
    return (emb or {}).get('nombre') or f'Embudo {pipeline_id}'

def nombre_etapa(subdomain, pipeline_id, status_id):
    """El nombre de la etapa. Hace falta el embudo: los ids de etapa son unicos
    por cuenta salvo 142 y 143, que Kommo reserva para ganado y perdido y por
    eso se repiten en TODOS los embudos con nombres distintos ('Leads ganados',
    'CITAS PROGRAMADAS', 'VENDEDOR CREADO'...). Buscar 142 sin saber el embudo
    devolveria el nombre de otro."""
    if status_id in (None, ''):
        return None
    emb = (EMBUDOS.get(subdomain, {}).get('embudos') or {}).get(str(pipeline_id)) or {}
    return (emb.get('etapas') or {}).get(str(status_id)) or f'Etapa {status_id}'

app = Flask(__name__)

DATABASE_URL = os.environ.get('DATABASE_URL')
if not DATABASE_URL:
    raise RuntimeError("DATABASE_URL no está configurada")

app.secret_key = os.environ.get('SECRET_KEY')
if not app.secret_key:
    app.secret_key = secrets.token_hex(32)
    print("⚠️  SECRET_KEY no configurada: usando una temporal. "
          "Los usuarios de PULSE se desloguean en cada deploy/restart. "
          "Configura SECRET_KEY en Render para que las sesiones persistan.")

def pulse_password(subdomain):
    return os.environ.get(f'PULSE_PW_{subdomain.upper()}')

def pulse_autorizado(subdomain):
    return bool(session.get(f'pulse_ok_{subdomain}'))

def _token_admin_ok():
    """El ADMIN_TOKEN tambien abre /pulse/data, ademas de la sesion.

    Para medir cuanto tarda el tablero desde afuera —scripts, el perfil de
    tiempos— sin tener que loguearse con la clave de cada cliente. El token
    ya abre /data y los backfills, que exponen mas que esto."""
    entregado = request.args.get('token', '')
    return bool(ADMIN_TOKEN) and bool(entregado) and secrets.compare_digest(entregado, ADMIN_TOKEN)

# Contadores de carga en memoria, para /health/carga. Se reinician con cada
# deploy; alcanza, porque lo que se busca es el pico durante una rafaga.
_CARGA = {
    'webhooks': 0,
    'hilos_maximo': 0,
    'cuando_el_maximo': None,
    'arranque': datetime.utcnow().isoformat(),
    # Formas conocidas en que este endpoint puede fallarle a Kommo. Ojo: para
    # Kommo tambien es "respuesta no valida" TARDAR mas de 2 segundos, no solo
    # devolver un codigo distinto de 2xx (ver /webhook).
    'hilos_rechazados': 0,
    'errores_body': 0,
    # La cola de webhooks (ver _encolar_webhook). cola_maxima es el pico de
    # pendientes: si se acerca a COLA_WEBHOOKS_MAX, los trabajadores no dan
    # abasto. descartados_cola_llena arriba de 0 son eventos perdidos.
    'cola_maxima': 0,
    'cuando_cola_maxima': None,
    'descartados_cola_llena': 0,
    # Fila de mensajes y conversaciones (22/12), aparte de la de leads.
    'cola_prioritaria_maxima': 0,
    'cuando_cola_prioritaria_maxima': None,
    'descartados_prioritaria': 0,
    # Avisos de cambio de etapa y de responsable que llegan solos: no se usan
    # (lo mismo viene en el de lead actualizado) y no entran a ninguna fila.
    'ignorados_duplicados': 0,
    'procesados_cola': 0,
    # Escrituras a la base. El 31/08/2026 Supabase entro en modo solo lectura y
    # estuvimos 43 horas recibiendo webhooks sin guardar uno solo. Nadie se
    # entero: cada fallo hacia un print y seguia, y este endpoint miraba hilos
    # y errores de body —los dos en cero— asi que informaba que todo iba bien.
    # El tablero se vacio en silencio y lo noto el cliente antes que nosotros.
    #
    # Contar los fallos es lo que habria avisado el mismo dia.
    'escrituras_ok': 0,
    'escrituras_fallidas': 0,
    'ultimo_error_escritura': None,
    'cuando_el_ultimo_error': None,
    # Eventos que llegaron y se decidio NO guardar (ver _que_guardar). Se
    # cuentan para que el ahorro sea visible y no un descarte a ciegas.
    'eventos_no_guardados': 0,
    # La ultima escritura que salio bien. Con esto "guardando" se recupera
    # solo cuando la base vuelve, en vez de quedar en falso hasta reiniciar.
    'cuando_ultima_escritura_ok': None,
    # Webhooks cuya escritura fallo y se volvieron a encolar, y los que se
    # dieron por perdidos despues de REINTENTOS_WEBHOOK intentos.
    'reintentos_cola': 0,
    'perdidos_tras_reintentos': 0,
}

# Momentos (monotonic) de los fallos de escritura recientes. "guardando" mira
# esta ventana y no el contador acumulado: un fallo de hace tres dias no dice
# nada del estado de ahora (revision del 26/09).
_fallos_recientes = deque(maxlen=5000)
VENTANA_SALUD_SEG = 900

def _fallos_en(seg):
    limite = time.monotonic() - seg
    return sum(1 for t in list(_fallos_recientes) if t >= limite)

def _escritura_ok():
    _CARGA['escrituras_ok'] += 1
    _CARGA['cuando_ultima_escritura_ok'] = datetime.utcnow().isoformat()

def _fallo_escritura(donde, e):
    """Una escritura a la base fallo: se CUENTA, no solo se imprime.

    'donde' nombra la tabla, para que el contador diga si falla todo o solo
    una. El mensaje de Postgres se guarda entero porque es el que da el
    diagnostico en una linea: 'cannot execute INSERT in a read-only
    transaction' fue el del 31/08, y tardamos dos dias en leerlo porque solo
    vivia en los logs de Render."""
    _CARGA['escrituras_fallidas'] += 1
    _CARGA['ultimo_error_escritura'] = f'{donde}: {e}'
    _CARGA['cuando_el_ultimo_error'] = datetime.utcnow().isoformat()
    _fallos_recientes.append(time.monotonic())
    # El trabajador de la cola mira esto para saber si tiene que reintentar
    # el webhook. Fuera de un trabajador el atributo no existe y no se toca.
    if hasattr(_hilo_local, 'fallos'):
        _hilo_local.fallos += 1
    print(f"❌ Error {donde}: {e}")

ADMIN_TOKEN = os.environ.get('ADMIN_TOKEN')
if not ADMIN_TOKEN:
    print("⚠️  ADMIN_TOKEN no configurada: /data, /respuestas y /backfill* "
          "responden 401. Configurala en Render para poder usarlos.")

def token_requerido(f):
    """Cierra los endpoints que devuelven datos de clientes o escriben en la base.

    Estaban abiertos: cualquiera con el link leia en /data los payloads crudos
    de Kommo — telefonos, nombres y texto de los mensajes de las seis cuentas —
    y podia disparar /backfill, que ESCRIBE y ademas es un GET, o sea que
    alcanzaba con que un crawler lo visitara.

    Es la misma exposicion que Supabase reporto como rls_disabled_in_public,
    por HTTP en vez de por la API REST.

    Sin ADMIN_TOKEN configurada se responde 401. Es preferible que estos
    endpoints dejen de funcionar a que queden abiertos por olvidar la variable:
    el fallo se nota enseguida, la exposicion no."""
    @wraps(f)
    def wrapper(*args, **kwargs):
        entregado = request.args.get('token', '')
        # compare_digest y no ==: la comparacion normal corta en la primera
        # letra distinta, y esa diferencia de tiempo permite adivinar el token
        # caracter por caracter.
        if not ADMIN_TOKEN or not secrets.compare_digest(entregado, ADMIN_TOKEN):
            return jsonify({'error': 'no autorizado'}), 401
        return f(*args, **kwargs)
    return wrapper

# ========================
# BASE DE DATOS
# ========================
# Conexion propia de cada hilo trabajador de la cola de webhooks. Ver get_conn.
_hilo_local = threading.local()

# Una conexion que no se uso en este tiempo se prueba antes de prestarla:
# Supabase corta las inactivas, y la primera escritura sobre una conexion
# muerta falla y pierde ese evento.
SEG_PARA_PROBAR_CONEXION = 60

class _ConexionDelHilo:
    """La conexion persistente del hilo, con un close() que NO la cierra.

    Las funciones guardar_* hacen get_conn() ... conn.close() en cada evento.
    Se escribieron asi cuando cada webhook tenia su propio hilo, y abrir una
    conexion a Supabase cuesta ~0,35 s de saludo TLS: un lead_update abria tres
    o cuatro. En una rafaga eran cientos de hilos abriendo conexiones a la vez.

    Con esto esas funciones no cambian: en los trabajadores de la cola,
    get_conn() entrega la conexion del hilo, y close() solo deshace lo que haya
    quedado a medias para que el evento siguiente arranque limpio."""
    def __init__(self, real):
        object.__setattr__(self, '_real', real)

    def __getattr__(self, nombre):
        return getattr(self._real, nombre)

    def __setattr__(self, nombre, valor):
        setattr(self._real, nombre, valor)

    def close(self):
        try:
            if not self._real.closed:
                self._real.rollback()
        except Exception:
            try:
                self._real.close()
            except Exception:
                pass
        _hilo_local.ultimo_uso = time.monotonic()

def _conexion_del_hilo():
    real = getattr(_hilo_local, 'conn', None)
    if real is not None and not real.closed:
        inactiva = time.monotonic() - getattr(_hilo_local, 'ultimo_uso', time.monotonic())
        if inactiva > SEG_PARA_PROBAR_CONEXION:
            try:
                c = real.cursor()
                c.execute('SELECT 1')
                c.close()
                real.rollback()
            except Exception:
                try:
                    real.close()
                except Exception:
                    pass
                real = None
    if real is None or real.closed:
        real = psycopg2.connect(DATABASE_URL, sslmode='require')
        _hilo_local.conn = real
    return _ConexionDelHilo(real)

def get_conn():
    if getattr(_hilo_local, 'reusar', False):
        return _conexion_del_hilo()
    return psycopg2.connect(DATABASE_URL, sslmode='require')

def _agregar_columna(c, tabla, columna, tipo):
    """ALTER TABLE ... ADD COLUMN solo si la columna NO existe.

    'ADD COLUMN IF NOT EXISTS' parece inofensivo, pero toma un bloqueo
    exclusivo sobre la tabla AUNQUE la columna ya este. init_db lo hacia
    nueve veces en cada arranque, y en un deploy el proceso nuevo arranca
    mientras el viejo sigue sirviendo el tablero: el 04/09 se cruzaron y
    Postgres mato una consulta con "deadlock detected". Preguntar primero al
    catalogo no bloquea nada."""
    c.execute(
        'SELECT 1 FROM information_schema.columns '
        'WHERE table_schema = %s AND table_name = %s AND column_name = %s',
        ('public', tabla, columna))
    if c.fetchone() is None:
        c.execute(f'ALTER TABLE {tabla} ADD COLUMN IF NOT EXISTS {columna} {tipo}')

def _activar_rls(c, tabla):
    """ENABLE ROW LEVEL SECURITY solo si no esta activo. Misma razon que
    _agregar_columna: el ALTER bloquea la tabla aunque no cambie nada."""
    c.execute('SELECT relrowsecurity FROM pg_class WHERE relname = %s', (tabla,))
    fila = c.fetchone()
    if fila is not None and not fila[0]:
        c.execute(f'ALTER TABLE {tabla} ENABLE ROW LEVEL SECURITY')

def init_db():
    conn = get_conn()
    # Cada sentencia en su propia transaccion. Antes iban todas en una y los
    # bloqueos de cada ALTER se acumulaban sobre todas las tablas hasta el
    # commit final: es la mitad del deadlock del 04/09 (la otra mitad era el
    # tablero reteniendo sus bloqueos de lectura, ver pulse_data).
    conn.autocommit = True
    c = conn.cursor()
    c.execute('''
        CREATE TABLE IF NOT EXISTS eventos (
            id SERIAL PRIMARY KEY,
            subdomain TEXT,
            tipo_evento TEXT,
            lead_id TEXT,
            timestamp BIGINT,
            raw_data TEXT,
            capturado_at TEXT
        )
    ''')
    c.execute('''
        CREATE TABLE IF NOT EXISTS tiempos_respuesta (
            id SERIAL PRIMARY KEY,
            subdomain TEXT,
            lead_id TEXT,
            f_ult_msj_cliente BIGINT,
            f_ult_msj_asesor BIGINT,
            tiempo_respuesta_seg INTEGER,
            capturado_at TEXT,
            UNIQUE (subdomain, lead_id, f_ult_msj_asesor)
        )
    ''')
    _agregar_columna(c, 'tiempos_respuesta', 'responsible_user_id', 'BIGINT')
    _agregar_columna(c, 'tiempos_respuesta', 'lead_nombre', 'TEXT')
    # Quien atendio segun el campo custom de la cuenta, cuando lo tiene. Es
    # distinto de responsible_user_id: ese es el DUEÑO del lead, y en las
    # cuentas que comparten usuario no identifica a nadie.
    _agregar_columna(c, 'tiempos_respuesta', 'asesor_nombre', 'TEXT')
    # Hora del PRIMER mensaje del cliente sin responder. 'F Ult msj cliente'
    # guarda el ULTIMO, asi que si el cliente escribe varias veces antes de que
    # le contesten, medir desde ahi subestima la espera (medido: 2.3x en la
    # mediana). NULL = no hay mensajes guardados de esa ventana; en ese caso se
    # cae al valor viejo.
    _agregar_columna(c, 'tiempos_respuesta', 'f_primer_msj_cliente', 'BIGINT')
    c.execute('''CREATE INDEX IF NOT EXISTS idx_tiempos_sub_lead
                 ON tiempos_respuesta (subdomain, lead_id, f_ult_msj_asesor)''')
    # _fecha_minima hace MIN(capturado_at) por subdominio en CADA carga del
    # dashboard. Sin este indice es un scan de toda la tabla eventos, y con un
    # solo worker de gunicorn ese scan bloquea el webhook que este entrando.
    c.execute('''CREATE INDEX IF NOT EXISTS idx_eventos_sub_capturado
                 ON eventos (subdomain, capturado_at)''')
    # Mensajes entrantes del cliente, uno por fila. Kommo solo manda webhook de
    # los entrantes, y hasta ahora quedaban enterrados dentro del JSON de
    # 'eventos', imposibles de consultar sin parsear todo.
    c.execute('''
        CREATE TABLE IF NOT EXISTS mensajes_cliente (
            subdomain TEXT,
            lead_id TEXT,
            ts BIGINT,
            PRIMARY KEY (subdomain, lead_id, ts)
        )
    ''')
    # Como se llama quien escribio. En la mayoria de las cuentas el lead no
    # tiene nombre propio —entra desde WhatsApp o Instagram y nadie lo
    # renombra— y el dashboard mostraba "(sin nombre)": 100% de los leads en
    # autonica y 70% en gruporegalado. Kommo manda el nombre en cada mensaje
    # entrante (author][name], con author][type] = external, o sea el cliente),
    # asi que se guarda aca y se usa cuando el lead no trae el suyo.
    _agregar_columna(c, 'mensajes_cliente', 'cliente_nombre', 'TEXT')
    # El id del mensaje en Kommo (01/10/2026). Con esto el clic en "Sin
    # responder" abre la conversacion parada en el mensaje que espera
    # respuesta, y no al final del chat. Kommo lo manda en cada aviso y hasta
    # ahora se descartaba; el de los mensajes viejos se recupera de 'eventos'
    # con /backfill-mensajes.
    _agregar_columna(c, 'mensajes_cliente', 'msg_id', 'TEXT')
    # La clave primaria es (subdomain, lead_id, ts), asi que 'ts' queda tercera
    # y una consulta por (subdomain, ts) no la puede usar. "Sin responder"
    # consulta exactamente asi —los mensajes desde el corte— y ahora ademas se
    # refresca sola cada minuto y medio, o sea muchas veces por sesion.
    c.execute('''CREATE INDEX IF NOT EXISTS idx_msjs_cliente_sub_ts
                 ON mensajes_cliente (subdomain, ts)''')
    c.execute('''
        CREATE TABLE IF NOT EXISTS leads_estado (
            subdomain TEXT,
            lead_id TEXT,
            responsible_user_id BIGINT,
            f_ult_msj_cliente BIGINT,
            f_ult_msj_asesor BIGINT,
            evento_ts BIGINT,
            actualizado_at TEXT,
            PRIMARY KEY (subdomain, lead_id)
        )
    ''')
    _agregar_columna(c, 'leads_estado', 'lead_nombre', 'TEXT')
    _agregar_columna(c, 'leads_estado', 'status_id', 'BIGINT')
    # El embudo. Llega en el 100% de los lead_update y hasta ahora se tiraba.
    # Sin esto no se puede filtrar por embudo, que es lo que se pidio en la
    # reunion: Camara China tiene 24 embudos y mezclarlos en un solo numero
    # hace que el dashboard promedie ventas con reclamos y con cursos.
    _agregar_columna(c, 'leads_estado', 'pipeline_id', 'BIGINT')
    # Tambien aca y no solo en tiempos_respuesta: las tarjetas de "Sin
    # responder" y "Atendidos hoy" leen esta tabla, y si mostraran el
    # responsable mientras el ranking muestra al asesor, el mismo lead
    # apareceria con dos nombres distintos en la misma pantalla.
    _agregar_columna(c, 'leads_estado', 'asesor_nombre', 'TEXT')

    # La HISTORIA del lead: una fila cada vez que cambia el responsable, el
    # campo Asesor, el embudo o la etapa, con desde cuando vale.
    #
    # leads_estado guarda un solo valor por lead y cada cambio pisa el
    # anterior. Para "Sin responder" eso esta bien —importa de quien es el lead
    # AHORA—, pero el analisis del periodo lo aplicaba a todas las respuestas:
    # si el lead paso del Asesor 1 al Asesor 2, las respuestas que dio el 1
    # quedaban a nombre del 2, y un filtro por etapa solo veia la etapa actual.
    #
    # Cada fila es el estado COMPLETO desde desde_ts, no solo lo que cambio:
    # asi el valor vigente en un momento es la ultima fila anterior, sin tener
    # que reconstruir nada. Un lead cambia pocas veces, asi que ocupa poco.
    c.execute('''
        CREATE TABLE IF NOT EXISTS leads_cambios (
            subdomain TEXT,
            lead_id TEXT,
            desde_ts BIGINT,
            responsible_user_id BIGINT,
            asesor_nombre TEXT,
            pipeline_id BIGINT,
            status_id BIGINT,
            PRIMARY KEY (subdomain, lead_id, desde_ts)
        )
    ''')

    # Mensajes SALIENTES: los que manda el asesor (o el bot) al cliente.
    #
    # Llegan bajo la clave 'outgoing_message[add][n]', no bajo 'message[add][n]'
    # como los entrantes. Por eso durante meses cayeron en tipo_evento
    # 'desconocido' y se concluyo que Kommo no los mandaba. Si los manda, pero
    # solo en las cuentas suscritas al evento add_outgoing_message.
    #
    # La clave es msg_id y no (lead_id, ts): el mismo asesor puede mandar dos
    # mensajes en el mismo segundo —pasa seguido, texto + foto— y ademas el
    # 28% de los salientes no trae lead_id, asi que no serviria como clave.
    #
    # NO se decide aca si el mensaje es de una persona o de un bot. Se guardan
    # user_id, author_type y autor_nombre crudos y la regla se aplica al leer,
    # porque la clasificacion todavia no esta resuelta: hay respuestas humanas
    # con user_id = 0 (el asesor contesto desde la app de WhatsApp y Kommo no
    # sabe quien fue) mezcladas con los saludos automaticos del Salesbot.
    c.execute('''
        CREATE TABLE IF NOT EXISTS mensajes_asesor (
            subdomain TEXT,
            msg_id TEXT,
            lead_id TEXT,
            ts BIGINT,
            user_id BIGINT,
            autor_nombre TEXT,
            author_type TEXT,
            chat_id TEXT,
            talk_id TEXT,
            origin TEXT,
            message_type TEXT,
            PRIMARY KEY (subdomain, msg_id)
        )
    ''')
    # Va aca y no junto al de mensajes_cliente: un indice sobre una tabla que
    # todavia no existe rompe init_db en una base vacia, y como init_db corre
    # al importar, la app no arrancaba en una instalacion nueva (revision del
    # 26/09). En una base existente el error no se veia.
    c.execute('''CREATE INDEX IF NOT EXISTS idx_msjs_asesor_sub_ts
                 ON mensajes_asesor (subdomain, ts)''')
    c.execute('''CREATE INDEX IF NOT EXISTS idx_msjs_asesor_lead
                 ON mensajes_asesor (subdomain, lead_id, ts)''')
    # Para el UPDATE que completa los lead_id que faltan.
    c.execute('''CREATE INDEX IF NOT EXISTS idx_msjs_asesor_chat
                 ON mensajes_asesor (subdomain, chat_id)
                 WHERE lead_id IS NULL''')

    # Puente chat -> lead. Los salientes traen chat_id siempre (100%) pero el
    # lead solo a veces (72% en tucoytico, 97% en Core Power). Los ENTRANTES
    # traen las dos cosas, asi que el mapa se arma con ellos y se usa para
    # completar los salientes huerfanos.
    #
    # La clave es chat_id y no talk_id: un mismo chat pasa por varios talk_id a
    # lo largo del tiempo (un lead tenia los talks 10838 y 16735 sobre un unico
    # chat), asi que talk_id no identifica la conversacion.
    c.execute('''
        CREATE TABLE IF NOT EXISTS conversaciones (
            subdomain TEXT,
            chat_id TEXT,
            lead_id TEXT,
            PRIMARY KEY (subdomain, chat_id)
        )
    ''')

    # Estado de cada conversacion (talk) de Kommo: abierta o CERRADA.
    #
    # "Sin responder" contaba leads cuya conversacion el asesor ya habia
    # cerrado en Kommo —el cliente dijo "gracias", no hacia falta contestar—.
    # Medido el 15/09/2026 en Camara China: 265 de 556 (48%), y 263 de 497
    # criticos. Llega por los eventos add_talk / update_talk: is_in_work 1 es
    # abierta, 0 cerrada (verificado contra el status de la API en 16 de 16).
    #
    # Una fila por talk y no por lead: cuando el cliente vuelve a escribir,
    # Kommo abre una conversacion NUEVA, asi que la que manda es la ultima.
    c.execute('''
        CREATE TABLE IF NOT EXISTS conversaciones_estado (
            subdomain TEXT,
            talk_id BIGINT,
            lead_id TEXT,
            abierta BOOLEAN,
            creada_ts BIGINT,
            actualizada_ts BIGINT,
            PRIMARY KEY (subdomain, talk_id)
        )
    ''')
    c.execute('''CREATE INDEX IF NOT EXISTS idx_conv_estado_lead
                 ON conversaciones_estado (subdomain, lead_id, talk_id)''')

    # Leads que ya no existen en Kommo (27/10). Pulse no recibe aviso cuando un
    # lead se elimina o se fusiona, y quedaban para siempre en "Sin respuesta
    # hace mas de 7 dias" con un link que da error. 'fusionado_en' es el lead
    # que quedo cuando fue una fusion; vacio, cuando se elimino sin mas.
    c.execute('''
        CREATE TABLE IF NOT EXISTS leads_eliminados (
            subdomain TEXT,
            lead_id TEXT,
            eliminado_ts BIGINT,
            fusionado_en TEXT,
            aplicado_ts BIGINT,
            PRIMARY KEY (subdomain, lead_id)
        )
    ''')
    # Hasta donde se revisaron los eventos de Kommo de cada cuenta.
    c.execute('''
        CREATE TABLE IF NOT EXISTS kommo_sync (
            subdomain TEXT,
            clave TEXT,
            valor BIGINT,
            PRIMARY KEY (subdomain, clave)
        )
    ''')

    # Supabase expone una API REST publica ademas de la conexion Postgres. Esta
    # app no la usa —se conecta por DATABASE_URL— pero la API sigue abierta, y
    # sin RLS cualquiera con la URL del proyecto puede leer estas tablas. En
    # 'eventos' eso son telefonos, nombres y texto de los mensajes de los
    # clientes de los 6 clientes.
    #
    # Se activa RLS SIN crear politicas: la API REST queda sin acceso, y la app
    # no se ve afectada porque se conecta como dueño de las tablas y el dueño
    # salta RLS. Va en init_db para que un deploy futuro no lo deje sin activar.
    for tabla in ('eventos', 'tiempos_respuesta', 'mensajes_cliente', 'leads_estado',
                  'mensajes_asesor', 'conversaciones', 'leads_cambios',
                  'conversaciones_estado', 'leads_eliminados', 'kommo_sync'):
        try:
            _activar_rls(c, tabla)
        except Exception as e:
            # No debe impedir el arranque: sin esto la app no procesa webhooks.
            print(f"⚠️  No se pudo activar RLS en {tabla}: {e}")
    conn.close()
    print("✅ Base de datos lista")

init_db()

# ========================
# HELPERS
# ========================
def get_custom_field(data, prefix, field_name):
    """Recorre los indices de custom_fields que realmente vienen en el payload.
    Un rango fijo (ej. range(20)) descarta en silencio los campos de leads con
    muchos custom fields: el lead deja de medirse sin ningun error visible."""
    for i in get_batch_indices(data, f'{prefix}[custom_fields]'):
        if data.get(f'{prefix}[custom_fields][{i}][name]') == field_name:
            val = data.get(f'{prefix}[custom_fields][{i}][values][0]')
            try:
                return int(val)
            except (TypeError, ValueError):
                return None
    return None

def get_custom_field_texto(data, prefix, field_name):
    """Igual que get_custom_field pero para campos de TEXTO o lista.

    Kommo aplana los dos tipos distinto y por eso hacen falta dos funciones:

        fecha:  [custom_fields][i][values][0]           -> 1786000000
        texto:  [custom_fields][i][values][0][value]    -> 'Ivis Anchundia'

    Leer un campo de texto con get_custom_field devuelve None sin ningun error
    —la clave plana no existe— asi que el campo parece vacio en vez de mal
    leido. Es exactamente lo que pasaba con 'Asesor' antes de mirarlo de cerca.
    """
    if not field_name:
        return None
    for i in get_batch_indices(data, f'{prefix}[custom_fields]'):
        if data.get(f'{prefix}[custom_fields][{i}][name]') == field_name:
            val = data.get(f'{prefix}[custom_fields][{i}][values][0][value]')
            val = (str(val).strip() if val is not None else '')[:120]
            return val or None
    return None

CAMPOS_DEFAULT = {'cliente': 'F Ult msj cliente', 'asesor': 'F ult msj asesor'}

def campo_quien_atendio_de(subdomain):
    """Nombre del campo custom que dice QUIEN atendio el lead.

    Ojo con no confundirlo con campos_de(subdomain)['asesor'], que es la FECHA
    del ultimo mensaje del asesor. Son dos campos distintos de Kommo y los dos
    tienen la palabra "asesor" en el nombre.

    Solo lo tienen las cuentas que comparten usuario de Kommo entre varias
    personas (hoy gruporegalado). Sin configurar, la cuenta mide por
    responsable exactamente como antes."""
    return PULSE_CONFIG.get(subdomain, {}).get('campo_quien_atendio')

def campos_de(subdomain):
    """Cada cuenta de Kommo nombra distinto sus campos custom de
    'ultimo mensaje cliente/asesor' (mayusculas, typos, sufijos).
    Se configuran por subdominio en PULSE_CONFIG['campos']."""
    return PULSE_CONFIG.get(subdomain, {}).get('campos', CAMPOS_DEFAULT)

def get_batch_indices(data, key_root):
    """Kommo aplana las listas en claves indexadas (message[add][0],
    message[add][1], ... / [custom_fields][0], [custom_fields][1], ...).
    Devuelve todos los índices realmente presentes bajo key_root."""
    idxs = set()
    pattern = re.compile(re.escape(key_root) + r'\[(\d+)\]')
    for k in data.keys():
        m = pattern.match(k)
        if m:
            idxs.add(int(m.group(1)))
    return sorted(idxs)

def prefix_de_lead(data, lead_id):
    """Ubica el prefijo leads[update][i] que corresponde a ESTE lead_id.

    Un mismo POST puede traer varios leads y en la tabla 'eventos' guardamos el
    payload completo en la fila de cada uno. Asumir el índice [0] al releer esas
    filas escribe las fechas del primer lead del batch bajo el lead_id de los
    demás. Devuelve None si el lead no está en el payload (mejor saltarlo que
    adivinar)."""
    for i in get_batch_indices(data, 'leads[update]'):
        if str(data.get(f'leads[update][{i}][id]')) == str(lead_id):
            return f'leads[update][{i}]'
    return None

def msjs_entrantes(data):
    """Extrae (lead_id, ts, nombre) de cada mensaje ENTRANTE del payload.

    Solo entrantes: Kommo no manda webhook de los mensajes del asesor (0 de
    ~5800 revisados en produccion tenian type=outgoing). Devuelve un set para
    que un mismo POST guardado varias veces no duplique.

    El nombre es el del autor del mensaje. Como solo entran los entrantes, el
    autor es siempre el cliente —se verifico author][type] = external en 150 de
    150 mensajes de tres cuentas— y es el unico nombre disponible para los
    leads que Kommo nunca bautizo."""
    salida = set()
    for i in get_batch_indices(data, 'message[add]'):
        pref = f'message[add][{i}]'
        if data.get(f'{pref}[type]') != 'incoming':
            continue
        lead_id = data.get(f'{pref}[element_id]')
        try:
            ts = int(data.get(f'{pref}[created_at]'))
        except (TypeError, ValueError):
            continue
        # El nombre puede faltar o venir vacio; el mensaje se guarda igual,
        # porque para medir la espera alcanza con lead_id y ts.
        nombre = (data.get(f'{pref}[author][name]') or '').strip()[:200] or None
        msg_id = str(data.get(f'{pref}[id]') or '').strip()[:120] or None
        if lead_id and ts:
            salida.add((str(lead_id), ts, nombre, msg_id))
    return salida

def insertar_msjs_cliente(cursor, subdomain, filas):
    """Inserta (lead_id, ts, nombre) en 'mensajes_cliente' en UNA sola ida.

    execute_values manda un INSERT multi-fila; executemany manda una sentencia
    por fila, y contra Supabase la latencia de red domina: en el backfill eso
    era la diferencia entre ~30 y varios miles de mensajes por segundo."""
    if not filas:
        return 0

    # Un mismo (lead_id, ts) no puede ir dos veces en el MISMO insert: con
    # ON CONFLICT DO UPDATE, Postgres aborta la sentencia entera con "cannot
    # affect row a second time". Pasa desapercibido hasta que ocurre, y
    # entonces se pierde la pagina completa del backfill.
    #
    # Puede darse porque 'filas' es un set de (lead_id, ts, nombre): el mismo
    # mensaje capturado dos veces con el contacto renombrado en el medio son
    # dos elementos distintos del set y una sola fila en la tabla. Se resuelve
    # antes de consultar, quedandose con la version que trae nombre.
    unicas = {}
    for fila in filas:
        lead_id, ts, nombre = fila[:3]
        msg_id = fila[3] if len(fila) > 3 else None
        clave = (lead_id, ts)
        previo = unicas.get(clave)
        if previo is None:
            unicas[clave] = (lead_id, ts, nombre, msg_id)
        else:
            unicas[clave] = (lead_id, ts, previo[2] or nombre, previo[3] or msg_id)

    # DO UPDATE y no DO NOTHING: los mensajes viejos ya estan guardados sin
    # nombre ni id, y con DO NOTHING el backfill no podria completarlos nunca.
    # Solo se completa lo que falta, nunca se pisa: reprocesar el historial es
    # idempotente.
    execute_values(
        cursor,
        'INSERT INTO mensajes_cliente (subdomain, lead_id, ts, cliente_nombre, msg_id) VALUES %s '
        'ON CONFLICT (subdomain, lead_id, ts) DO UPDATE '
        'SET cliente_nombre = COALESCE(mensajes_cliente.cliente_nombre, EXCLUDED.cliente_nombre), '
        '    msg_id         = COALESCE(mensajes_cliente.msg_id,         EXCLUDED.msg_id) '
        'WHERE (mensajes_cliente.cliente_nombre IS NULL AND EXCLUDED.cliente_nombre IS NOT NULL) '
        '   OR (mensajes_cliente.msg_id IS NULL AND EXCLUDED.msg_id IS NOT NULL)',
        [(subdomain, l, t, n, m) for l, t, n, m in unicas.values()]
    )
    return len(unicas)

def guardar_msjs_entrantes(subdomain, data):
    """Guarda los mensajes entrantes de UN payload (camino del webhook).

    Es la fuente para saber cuando empezo a esperar el cliente."""
    filas = msjs_entrantes(data)
    if not filas:
        return 0
    conn = get_conn()
    try:
        c = conn.cursor()
        n = insertar_msjs_cliente(c, subdomain, filas)
        conn.commit()
        _escritura_ok()
        return n
    except Exception as e:
        _fallo_escritura('mensajes_cliente', e)
        return 0
    finally:
        conn.close()

# ========================
# MENSAJES SALIENTES (del asesor)
# ========================
def msjs_salientes(data):
    """Extrae los mensajes SALIENTES del payload: los que se le mandan al cliente.

    Vienen bajo 'outgoing_message[add][n]'. Kommo los manda solo si la cuenta
    esta suscrita al evento add_outgoing_message, que no aparece en la pantalla
    de Kommo y hay que activar por API (scripts/suscribir_salientes.py).

    Se devuelve todo crudo, sin decidir si es del asesor o de un bot: esa regla
    no esta cerrada todavia. Lo unico seguro medido hasta ahora es que
    author][name] = 'Salesbot' es automatico, y que user_id = 0 NO alcanza para
    descartar, porque el asesor que contesta desde la app de WhatsApp llega con
    user_id 0 y nombre 'WhatsApp Business'.

    Clave por msg_id para que un mismo POST reprocesado no duplique."""
    salida = {}
    for i in get_batch_indices(data, 'outgoing_message[add]'):
        p = f'outgoing_message[add][{i}]'
        msg_id = str(data.get(f'{p}[id]') or '').strip()
        if not msg_id:
            continue
        try:
            ts = int(data.get(f'{p}[created_at]'))
        except (TypeError, ValueError):
            continue
        uid = str(data.get(f'{p}[author][user_id]') or '0').strip()
        salida[msg_id] = {
            'msg_id':       msg_id[:120],
            # element_id falta en ~1 de cada 4; se completa despues por chat_id.
            'lead_id':      str(data.get(f'{p}[element_id]') or '').strip() or None,
            'ts':           ts,
            'user_id':      int(uid) if uid.lstrip('-').isdigit() else 0,
            # Kommo escapa el nombre para HTML: llega "Ventas Tuco&amp;Tico".
            # Sin desescapar, ese &amp; termina impreso tal cual en el ranking.
            'autor_nombre': html.unescape(
                (data.get(f'{p}[author][name]') or '').strip())[:200] or None,
            'author_type':  (data.get(f'{p}[author][type]') or '').strip()[:40] or None,
            'chat_id':      str(data.get(f'{p}[chat_id]') or '').strip() or None,
            'talk_id':      str(data.get(f'{p}[talk_id]') or '').strip() or None,
            'origin':       (data.get(f'{p}[origin]') or '').strip()[:40] or None,
            'message_type': (data.get(f'{p}[message_type]') or '').strip()[:40] or None,
        }
    return list(salida.values())

def chats_de_entrantes(data):
    """(chat_id, lead_id) de cada mensaje ENTRANTE.

    Es el puente para los salientes que no traen lead. Sale de los entrantes
    porque son los unicos que traen las dos cosas juntas."""
    salida = {}
    for i in get_batch_indices(data, 'message[add]'):
        p = f'message[add][{i}]'
        chat = str(data.get(f'{p}[chat_id]') or '').strip()
        lead = str(data.get(f'{p}[element_id]') or '').strip()
        if chat and lead:
            salida[chat] = lead
    return salida

def insertar_conversaciones(cursor, subdomain, mapa):
    """Guarda el mapa chat -> lead. DO NOTHING y no DO UPDATE: si un chat ya
    esta asociado a un lead, reasignarlo movería mensajes viejos a otro lead."""
    if not mapa:
        return 0
    execute_values(
        cursor,
        'INSERT INTO conversaciones (subdomain, chat_id, lead_id) VALUES %s '
        'ON CONFLICT (subdomain, chat_id) DO NOTHING',
        [(subdomain, chat, lead) for chat, lead in mapa.items()]
    )
    return len(mapa)

def insertar_msjs_asesor(cursor, subdomain, filas):
    """Inserta los salientes en UNA sola ida, como los entrantes.

    ON CONFLICT DO UPDATE solo sobre lead_id: un mensaje puede haberse guardado
    sin lead y completarse despues. El resto de los campos no cambia nunca, asi
    que reprocesar el historial es idempotente."""
    if not filas:
        return 0
    # Un msg_id repetido dentro del MISMO insert aborta la sentencia entera con
    # "cannot affect row a second time" y se pierde la pagina completa.
    unicas = {}
    for f in filas:
        previo = unicas.get(f['msg_id'])
        if previo is None or (previo['lead_id'] is None and f['lead_id']):
            unicas[f['msg_id']] = f
    execute_values(
        cursor,
        'INSERT INTO mensajes_asesor (subdomain, msg_id, lead_id, ts, user_id, '
        'autor_nombre, author_type, chat_id, talk_id, origin, message_type) VALUES %s '
        'ON CONFLICT (subdomain, msg_id) DO UPDATE '
        'SET lead_id = COALESCE(mensajes_asesor.lead_id, EXCLUDED.lead_id), '
        # Tambien el nombre: sale del mismo payload y es deterministico, asi que
        # refrescarlo permite corregir hacia atras (por ejemplo el &amp;) con
        # solo volver a correr el backfill.
        '    autor_nombre = EXCLUDED.autor_nombre',
        [(subdomain, f['msg_id'], f['lead_id'], f['ts'], f['user_id'], f['autor_nombre'],
          f['author_type'], f['chat_id'], f['talk_id'], f['origin'], f['message_type'])
         for f in unicas.values()]
    )
    return len(unicas)

# Completa los salientes que quedaron sin lead usando el mapa chat -> lead.
# Hace falta un paso aparte porque el entrante que revela el lead puede llegar
# DESPUES del saliente (o no haber llegado todavia cuando se guardo).
SQL_COMPLETAR_LEAD_SALIENTE = '''
    UPDATE mensajes_asesor m
       SET lead_id = c.lead_id
      FROM conversaciones c
     WHERE m.subdomain = c.subdomain
       AND m.chat_id   = c.chat_id
       AND m.lead_id IS NULL
       AND m.subdomain = %s
'''

def _completar_lead_de_chats(conn, subdomain, chats):
    """Pone el lead a los salientes huerfanos de estos chats.

    Corre DESPUES de confirmar la escritura, en los dos caminos: al guardar un
    saliente y al guardar un vinculo chat -> lead. Con cuatro trabajadores, el
    saliente y el entrante del mismo chat pueden procesarse a la vez; si el
    UPDATE fuera dentro de cada transaccion, ninguno veria lo del otro sin
    confirmar y el saliente quedaria huerfano. Hecho despues del commit,
    el que termina segundo siempre ve lo que confirmo el primero.

    Un fallo aca no pierde nada: el saliente ya esta guardado, y lo completa
    la proxima pasada o /backfill-salientes."""
    chats = sorted({ch for ch in chats if ch})
    if not chats:
        return
    try:
        c = conn.cursor()
        c.execute(
            'UPDATE mensajes_asesor m SET lead_id = c.lead_id '
            'FROM conversaciones c '
            'WHERE m.subdomain = c.subdomain AND m.chat_id = c.chat_id '
            'AND m.lead_id IS NULL AND m.subdomain = %s AND m.chat_id = ANY(%s)',
            (subdomain, chats))
        conn.commit()
    except Exception as e:
        conn.rollback()
        _fallo_escritura('mensajes_asesor (completar lead)', e)

def guardar_msjs_salientes(subdomain, data):
    """Camino del webhook: guarda los salientes de UN payload."""
    filas = msjs_salientes(data)
    if not filas:
        return 0
    conn = get_conn()
    try:
        c = conn.cursor()
        n = insertar_msjs_asesor(c, subdomain, filas)
        conn.commit()
        _escritura_ok()
        # Los que llegaron sin lead se completan si el chat ya se conoce.
        # DESPUES del commit y en su propia transaccion: ver
        # _completar_lead_de_chats.
        _completar_lead_de_chats(
            conn, subdomain, [f['chat_id'] for f in filas if not f['lead_id'] and f['chat_id']])
        return n
    except Exception as e:
        conn.rollback()
        _fallo_escritura('mensajes_asesor', e)
        return 0
    finally:
        conn.close()

def guardar_conversaciones(subdomain, data):
    """Camino del webhook: guarda el mapa chat -> lead de los entrantes."""
    mapa = chats_de_entrantes(data)
    if not mapa:
        return 0
    conn = get_conn()
    try:
        c = conn.cursor()
        n = insertar_conversaciones(c, subdomain, mapa)
        conn.commit()
        _escritura_ok()
        # El vinculo nuevo completa los salientes que llegaron ANTES que el
        # entrante que revela el lead (revision del 26/09): sin esto quedaban
        # sin lead hasta que llegara otro saliente del mismo chat.
        _completar_lead_de_chats(conn, subdomain, list(mapa))
        return n
    except Exception as e:
        conn.rollback()
        _fallo_escritura('conversaciones', e)
        return 0
    finally:
        conn.close()

def conversaciones_del_payload(data):
    """Estado de cada conversacion de talk[add] y talk[update] del payload.

    Solo las de un lead (entity_type = lead): las de un contacto suelto no
    tienen a quien sacar de "Sin responder". Sin is_in_work se descarta: leerlo
    como cerrada sacaria de la lista a alguien que espera respuesta, y es
    preferible un lead de mas a uno escondido."""
    filas = {}
    for raiz in ('talk[add]', 'talk[update]'):
        for i in get_batch_indices(data, raiz):
            p = f'{raiz}[{i}]'
            if str(data.get(f'{p}[entity_type]') or '').strip() != 'lead':
                continue
            talk = _entero_o_none(data.get(f'{p}[talk_id]'))
            lead = _entero_o_none(data.get(f'{p}[entity_id]'))
            actualizada = _entero_o_none(data.get(f'{p}[updated_at]'))
            en_curso = data.get(f'{p}[is_in_work]')
            if not talk or not lead or actualizada is None or en_curso is None:
                continue
            fila = {
                'talk_id':        talk,
                'lead_id':        str(lead),
                'abierta':        str(en_curso).strip().lower() in ('1', 'true'),
                'creada_ts':      _entero_o_none(data.get(f'{p}[created_at]')),
                'actualizada_ts': actualizada,
            }
            previa = filas.get(talk)
            if previa is None or actualizada >= previa['actualizada_ts']:
                filas[talk] = fila
    return list(filas.values())

def insertar_conversaciones_estado(cursor, subdomain, filas):
    """Upsert por talk. Un evento mas viejo no pisa uno mas nuevo: Kommo no
    garantiza el orden, y la carga desde la API puede llegar despues de un
    webhook reciente."""
    if not filas:
        return 0
    # Un talk repetido en el mismo INSERT aborta la sentencia entera.
    unicas = {}
    for f in filas:
        previa = unicas.get(f['talk_id'])
        if previa is None or f['actualizada_ts'] >= previa['actualizada_ts']:
            unicas[f['talk_id']] = f
    execute_values(
        cursor,
        'INSERT INTO conversaciones_estado '
        '(subdomain, talk_id, lead_id, abierta, creada_ts, actualizada_ts) VALUES %s '
        'ON CONFLICT (subdomain, talk_id) DO UPDATE SET '
        '    lead_id        = EXCLUDED.lead_id, '
        '    abierta        = EXCLUDED.abierta, '
        '    creada_ts      = COALESCE(conversaciones_estado.creada_ts, EXCLUDED.creada_ts), '
        '    actualizada_ts = EXCLUDED.actualizada_ts '
        'WHERE EXCLUDED.actualizada_ts >= conversaciones_estado.actualizada_ts',
        [(subdomain, f['talk_id'], f['lead_id'], f['abierta'], f['creada_ts'], f['actualizada_ts'])
         for f in unicas.values()])
    return len(unicas)

def guardar_conversaciones_estado(subdomain, data):
    """Camino del webhook: guarda si cada conversacion quedo abierta o cerrada."""
    filas = conversaciones_del_payload(data)
    if not filas:
        return 0
    conn = get_conn()
    try:
        c = conn.cursor()
        n = insertar_conversaciones_estado(c, subdomain, filas)
        conn.commit()
        _escritura_ok()
        return n
    except Exception as e:
        conn.rollback()
        _fallo_escritura('conversaciones_estado', e)
        return 0
    finally:
        conn.close()

# ========================
# GUARDAR EVENTO
# ========================
# Los unicos tipos cuyo JSON crudo se vuelve a LEER: los backfills lo releen
# para reconstruir hacia atras (/backfill, /backfill-mensajes,
# /backfill-salientes, /backfill-embudo). Del resto solo importa que llego.
TIPOS_CON_CRUDO = {'mensaje', 'mensaje_saliente', 'lead_update'}

# Cuantos ejemplos completos se guardan de cada FORMA de evento desconocido.
# Con uno alcanzaria para ver que trae; van 3 por si el primero llega vacio o
# recortado. Pasados esos, el evento no se guarda: ya sabemos que existe y que
# no lo usamos, y la fila numero 40.000 no agrega nada.
EJEMPLOS_POR_FORMA = 3

# Techo de formas distintas a recordar. Sin techo, un payload raro que cambie
# de claves seguido haria crecer este diccionario sin limite dentro del
# proceso. 500 es holgado: hoy Kommo manda una docena de formas.
TOPE_FORMAS = 500

# Formas de payload ya vistas EN ESTE PROCESO, con cuantas guardamos de cada
# una. Se reinicia con cada deploy a proposito: lo que se busca es poder mirar
# un evento nuevo, no acumular copias del mismo.
_FORMAS_VISTAS = Counter()

def _que_guardar(tipo_evento, data):
    """Decide si el evento se guarda, y con cuanto detalle.

    Devuelve (guardar, raw_data). guardar=False significa que el evento no
    deja fila: se cuenta en /health/carga y nada mas.

    Esto es lo que lleno el disco. Estabamos suscritos a 60 eventos de Kommo y
    leemos 5: los otros 55 —talk, contacts, notes, tasks, catalogos— caian en
    tipo_evento='desconocido' y se guardaban ENTEROS. 278.147 filas que nadie
    releyo nunca, y contacts[update] trae todos los campos personalizados del
    contacto. El 31/08/2026 la base llego al limite, Supabase la puso en modo
    solo lectura y estuvimos 43 horas recibiendo sin guardar nada.

    La regla queda al reves que antes:

      mensaje / mensaje_saliente / lead_update
          fila + JSON entero. Son los unicos que los backfills releen.
      lead_status / lead_responsible
          fila sin JSON. Queda el registro de que el evento llego, que es lo
          unico que se mira, y se va lo que pesa.
      desconocido
          los primeros EJEMPLOS_POR_FORMA de cada forma, enteros. El resto no
          se guarda.

    Guardar esos primeros ejemplos no es un lujo: asi descubrimos que Kommo SI
    manda los mensajes salientes, bajo una clave que no estabamos mirando. Lo
    que no hacia falta era la copia numero mil."""
    if tipo_evento in TIPOS_CON_CRUDO:
        return True, json.dumps(data)

    if tipo_evento != 'desconocido':
        return True, None

    patrones = sorted({re.sub(r'\[\d+\]', '[n]', k) for k in data})
    firma = '|'.join(patrones)
    vistas = _FORMAS_VISTAS.get(firma, 0)
    if vistas >= EJEMPLOS_POR_FORMA:
        return False, None
    if vistas == 0 and len(_FORMAS_VISTAS) >= TOPE_FORMAS:
        return False, None
    _FORMAS_VISTAS[firma] = vistas + 1
    return True, json.dumps(data)

def guardar_evento(subdomain, tipo_evento, lead_id, timestamp, data):
    guardar, crudo = _que_guardar(tipo_evento, data)
    if not guardar:
        # Se cuenta, no se descarta en silencio: si algun dia hay que volver a
        # mirar un evento que hoy ignoramos, este numero dice cuanto nos
        # estamos perdiendo y /health/desconocidos tiene los ejemplos.
        _CARGA['eventos_no_guardados'] += 1
        return
    conn = get_conn()
    c = conn.cursor()
    try:
        c.execute('''
            INSERT INTO eventos (subdomain, tipo_evento, lead_id, timestamp, raw_data, capturado_at)
            VALUES (%s, %s, %s, %s, %s, %s)
        ''', (
            subdomain,
            tipo_evento,
            lead_id,
            int(timestamp) if timestamp else None,
            crudo,
            datetime.now().isoformat()
        ))
        conn.commit()
        _escritura_ok()
        print(f"💾 {subdomain} | {tipo_evento} | lead: {lead_id}")
    except Exception as e:
        _fallo_escritura('eventos', e)
    finally:
        conn.close()

def nombre_asesor(responsible_user_id):
    if responsible_user_id in (None, '', 0, '0'):
        return None
    return ASESORES.get(int(responsible_user_id), f'Usuario {responsible_user_id}')

def nombre_de_remitente(user_id, nombre_del_mensaje):
    """Como se llama el que mando un mensaje saliente.

    Manda NUESTRA lista sobre el nombre que viene en el mensaje, cuando el
    user_id se conoce. Los dos son la misma persona escrita distinto —Kommo
    manda "Luis Marroquin" y nuestra lista dice "Luis Marroquín"— y esa tilde
    partia al mismo asesor en dos filas del ranking: 310 respuestas bajo una
    grafia y 22 bajo la otra, cada una con su mediana y ninguna real.

    Se elige nuestra lista y no la de Kommo porque es la unica que tambien
    cubre lo anterior al corte, donde solo hay responsible_user_id. Si mandara
    el nombre del mensaje, el mismo asesor volveria a partirse en dos: una
    grafia antes del corte y otra despues.

    Con user_id 0 —bots e integraciones como Wazzup— no hay a quien resolver y
    queda el nombre del mensaje, que es el del canal."""
    if user_id:
        propio = nombre_asesor(user_id)
        # nombre_asesor devuelve 'Usuario 123' cuando no lo conoce. Ahi el
        # nombre del mensaje dice mas que un numero.
        if propio and not propio.startswith('Usuario '):
            return propio
    return nombre_del_mensaje

# Autor de un saliente recuperado del registro de eventos de Kommo cuando no
# se puede saber si fue el bot o una persona (01/10/2026). El registro no trae
# el nombre del remitente: por WhatsApp, con usuario 0, el Salesbot y una
# persona escribiendo desde WhatsApp Lite/Business/Wazzup son identicos, y
# comparten canal en las seis cuentas (medido: en Autonica 698 del bot contra
# 9.580 de personas, los dos por waba).
#
# Se trata como automatico: cuenta como respuesta para "Sin responder" —que
# acepta cualquier saliente, bot incluido— pero NO cierra la espera de una
# persona ni entra en la mediana ni en el ranking (ver _registros_de_mensajes).
# Asi el relleno arregla la lista sin inventar tiempos de atencion.
AUTOR_DESCONOCIDO = 'Autor desconocido (registro de Kommo)'

def remitentes_auto_de(subdomain):
    """Los remitentes que no son personas en esta cuenta."""
    return set(PULSE_CONFIG.get(subdomain, {}).get(
        'remitentes_automaticos', REMITENTES_AUTOMATICOS)) | {AUTOR_DESCONOCIDO}

# Canales donde el usuario 0 puede ser el bot O una persona. Fuera de estos
# (Instagram, Facebook, TikTok) el usuario 0 fue siempre el bot: medido en las
# seis cuentas sobre todo lo capturado hasta el 01/10, 0 mensajes de persona.
CANALES_AMBIGUOS = ('waba', 'com.amocrm.amocrmwa', 'com.wazzup.whatsapp')

def _autor_de_registro(user_id, origin):
    """Nombre de autor para un saliente que viene del registro de eventos.

    Con usuario de Kommo, el de nuestra lista: es el mismo nombre que usa el
    webhook, asi que el soporte (6767570) se reconoce como bot igual que
    siempre. Con usuario 0, depende del canal (ver CANALES_AMBIGUOS)."""
    if user_id:
        nombre = ASESORES.get(int(user_id))
        return nombre
    o = (origin or '').lower()
    if not o or o in CANALES_AMBIGUOS or 'whatsapp' in o:
        return AUTOR_DESCONOCIDO
    if o.startswith('instagram'):
        return 'Instagram'
    if o.startswith('facebook'):
        return 'Facebook'
    return 'Salesbot'

def asesor_de_registro(r):
    """Quien atendio una respuesta.

    Cuatro fuentes, en este orden:

      1. Si el mensaje lo mando un BOT, gana el nombre del bot. Va primero
         porque el campo custom es del LEAD, no del mensaje: si el Salesbot
         saluda en un lead que atiende Ivis, atribuirle a Ivis esa respuesta de
         4 segundos le mejora la mediana con algo que no hizo.
      2. El campo custom 'Asesor' del lead. Solo lo carga Camara China, y ahi
         es mejor que el remitente del mensaje: todos comparten el usuario
         'Ventas', asi que el mensaje dice 'Ventas' y el campo dice la persona.
      3. Quien mando el mensaje, PERO solo si Kommo lo identifico.
      4. El responsable del lead, que es lo unico que habia antes del corte.

    Y si no hay ninguna de las cuatro, devuelve None y el ranking lo agrupa
    bajo 'Sin asignar'.

    Sobre el paso 3: user_id 0 significa que la respuesta salio por un canal
    compartido —WhatsApp Lite, Wazzup, la app de WhatsApp Business— y entonces
    el nombre que trae el mensaje es el del CANAL, no el de quien apreto
    enviar. Medido sobre las seis cuentas: 5.994 de 17.820 salientes, el 34%,
    llegan asi. Poner "WhatsApp Lite" en el ranking no dice nada de nadie; el
    responsable del lead, al menos, es una persona.

    Donde el canal SI identifica al usuario —Ventas Directas, o cualquier
    respuesta desde la web— el paso 3 sigue ganandole al responsable, que es
    lo correcto: ahi sabemos quien contesto de verdad y el responsable seria
    una aproximacion peor.

    La regla vive en un solo lugar porque la usan el ranking, la tendencia
    diaria y el detalle de la distribucion; si se separan, el dashboard puede
    mostrar un nombre en el ranking y otro distinto al abrir la franja."""
    if r.get('respondio_auto'):
        return r.get('respondio_nombre')
    if r.get('asesor_nombre'):
        return r['asesor_nombre']
    if r.get('respondio_user_id'):
        return r.get('respondio_nombre')
    return nombre_asesor(r.get('responsible_user_id'))

def guardar_tiempo_respuesta(subdomain, lead_id, f_cliente, f_asesor, responsible_user_id=None,
                             lead_nombre=None, asesor_nombre=None):
    tiempo_seg = f_asesor - f_cliente
    conn = get_conn()
    c = conn.cursor()
    try:
        c.execute('''
            INSERT INTO tiempos_respuesta
                (subdomain, lead_id, f_ult_msj_cliente, f_ult_msj_asesor, tiempo_respuesta_seg, capturado_at, responsible_user_id, lead_nombre, asesor_nombre)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (subdomain, lead_id, f_ult_msj_asesor)
            DO UPDATE SET responsible_user_id = EXCLUDED.responsible_user_id,
                          lead_nombre   = EXCLUDED.lead_nombre,
                          -- COALESCE y no pisar a secas: si el lead se toca
                          -- despues sin el campo cargado, se perderia quien
                          -- habia atendido.
                          asesor_nombre = COALESCE(EXCLUDED.asesor_nombre, tiempos_respuesta.asesor_nombre)
        ''', (subdomain, lead_id, f_cliente, f_asesor, tiempo_seg, datetime.now().isoformat(), responsible_user_id, lead_nombre, asesor_nombre))
        conn.commit()
        _escritura_ok()
        print(f"⏱️  {subdomain} | lead {lead_id} | asesor respondió en {tiempo_seg // 60}min {tiempo_seg % 60}s")
    except Exception as e:
        _fallo_escritura('tiempos_respuesta', e)
    finally:
        conn.close()

def guardar_lead_estado(subdomain, lead_id, responsible_user_id, f_cliente, f_asesor, evento_ts,
                        lead_nombre=None, status_id=None, asesor_nombre=None,
                        pipeline_id=None):
    """Guarda el estado vigente del lead (quién es responsable, cuándo escribió
    cliente/asesor por última vez, en qué status esta). Se llama en CADA
    leads[update], sin importar quién respondió último. evento_ts evita que
    un evento viejo (ej. reprocesado por /backfill) pise un estado más reciente.

    status_id 142/143 son constantes reservadas de Kommo (Ganado/Perdido),
    iguales en todas las cuentas - se usan para filtrar "solo abiertas"."""
    if not evento_ts:
        return
    conn = get_conn()
    c = conn.cursor()
    try:
        c.execute('''
            INSERT INTO leads_estado
                (subdomain, lead_id, responsible_user_id, f_ult_msj_cliente, f_ult_msj_asesor, evento_ts, actualizado_at, lead_nombre, status_id, asesor_nombre, pipeline_id)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (subdomain, lead_id) DO UPDATE SET
                responsible_user_id = COALESCE(EXCLUDED.responsible_user_id, leads_estado.responsible_user_id),
                f_ult_msj_cliente   = COALESCE(EXCLUDED.f_ult_msj_cliente,   leads_estado.f_ult_msj_cliente),
                f_ult_msj_asesor    = COALESCE(EXCLUDED.f_ult_msj_asesor,    leads_estado.f_ult_msj_asesor),
                evento_ts           = EXCLUDED.evento_ts,
                actualizado_at      = EXCLUDED.actualizado_at,
                lead_nombre         = COALESCE(EXCLUDED.lead_nombre,         leads_estado.lead_nombre),
                status_id           = COALESCE(EXCLUDED.status_id,           leads_estado.status_id),
                asesor_nombre       = COALESCE(EXCLUDED.asesor_nombre,       leads_estado.asesor_nombre),
                pipeline_id         = COALESCE(EXCLUDED.pipeline_id,         leads_estado.pipeline_id)
            WHERE EXCLUDED.evento_ts >= leads_estado.evento_ts
        ''', (subdomain, lead_id, responsible_user_id, f_cliente, f_asesor, int(evento_ts), datetime.now().isoformat(), lead_nombre, status_id, asesor_nombre, pipeline_id))
        conn.commit()
        _escritura_ok()
    except Exception as e:
        _fallo_escritura('leads_estado', e)
        conn.close()
        return

    # La historia va aparte y DESPUES del commit: si falla, el estado vigente
    # ya quedo guardado, y "Sin responder" depende de ese y no de la historia.
    # Reusa la misma conexion: cada conexion nueva a Supabase cuesta ~0,35 s.
    try:
        estado = _normalizar_estado(evento_ts, responsible_user_id, asesor_nombre,
                                    pipeline_id, status_id)
        historias = _historias_de(c, subdomain, [str(lead_id)])
        _escribir_cambios(c, subdomain, _cambios_nuevos(historias, [(str(lead_id), estado)]))
        conn.commit()
    except Exception as e:
        conn.rollback()
        _fallo_escritura('leads_cambios', e)
    finally:
        conn.close()

# ------------------------------------------------------------------------------
# Historia del lead (tabla leads_cambios)
# ------------------------------------------------------------------------------
# Lo que se sigue en el tiempo. Son los cuatro datos con los que el dashboard
# agrupa o filtra una respuesta: a quien se le atribuye y en que embudo estaba.
CAMPOS_HISTORIA = ('responsible_user_id', 'asesor_nombre', 'pipeline_id', 'status_id')

def _entero_o_none(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return None

def _normalizar_estado(desde_ts, responsible_user_id, asesor_nombre, pipeline_id, status_id):
    """El estado de un lead_update con los tipos de la base.

    Kommo manda los ids como texto y la base los devuelve como numero. Sin
    normalizar, '123' != 123 y cada evento pareceria un cambio: la tabla se
    llenaria con una fila por evento, que es justo lo que se quiere evitar."""
    return {
        'desde_ts':            _entero_o_none(desde_ts),
        'responsible_user_id': _entero_o_none(responsible_user_id),
        'asesor_nombre':       (str(asesor_nombre).strip() if asesor_nombre else '') or None,
        'pipeline_id':         _entero_o_none(pipeline_id),
        'status_id':           _entero_o_none(status_id),
    }

def _estado_de_evento(data, prefix, subdomain):
    """_normalizar_estado leyendo directo del payload crudo de un lead_update."""
    return _normalizar_estado(
        data.get(f'{prefix}[updated_at]'),
        data.get(f'{prefix}[responsible_user_id]'),
        get_custom_field_texto(data, prefix, campo_quien_atendio_de(subdomain)),
        data.get(f'{prefix}[pipeline_id]'),
        data.get(f'{prefix}[status_id]'),
    )

def _vigente_en(historia, ts, claves=None):
    """La fila de la historia que valia en 'ts': la ultima que empezo antes o en
    ese mismo segundo. 'historia' va ordenada por desde_ts; 'claves' son sus
    desde_ts ya extraidos, para no rearmarlos en cada llamada cuando se buscan
    miles de respuestas.

    Antes de la primera fila conocida devuelve la PRIMERA, no None. La historia
    arranca con el primer lead_update que capturamos, pero ese estado ya valia
    desde antes: el lead no nacio en ese momento. Y es mejor aproximacion que el
    estado actual, que es lo que se usaba para todo hasta ahora."""
    if not historia:
        return None
    if claves is None:
        claves = [h['desde_ts'] for h in historia]
    i = bisect.bisect_right(claves, ts)
    return historia[i - 1] if i else historia[0]

def _fila_de_cambio(vigente, nuevo):
    """La fila a agregar a la historia por este evento, o None si no cambio nada.

    Un valor que falta en el evento se completa con el vigente, igual que hace
    leads_estado con COALESCE: Kommo no manda el campo Asesor cuando esta
    vacio, y sin esto cualquier evento sin el campo "borraria" quien atendia."""
    if not nuevo.get('desde_ts'):
        return None
    base = vigente or {}
    fila = {k: nuevo[k] if nuevo.get(k) is not None else base.get(k)
            for k in CAMPOS_HISTORIA}
    if all(fila[k] is None for k in CAMPOS_HISTORIA):
        return None
    if vigente is not None and all(fila[k] == vigente.get(k) for k in CAMPOS_HISTORIA):
        return None
    fila['desde_ts'] = nuevo['desde_ts']
    return fila

def _cambios_nuevos(historias, eventos):
    """Que filas hay que escribir para registrar estos eventos.

    historias: {lead_id: [filas ordenadas por desde_ts]}, lo que ya esta en la
               base. Se actualiza en el lugar, asi un evento ve los anteriores
               del mismo lote.
    eventos:   [(lead_id, estado)] en cualquier orden.

    Cada evento se compara contra lo que valia EN SU MOMENTO, no contra la
    ultima fila. Kommo no garantiza el orden de llegada, y el backfill escribe
    eventos viejos cuando la historia ya tiene filas nuevas del webhook: si se
    comparara contra la ultima, un cambio del pasado se perderia o quedaria
    fechado mal.

    Devuelve {(lead_id, desde_ts): fila}. La clave evita escribir dos veces la
    misma fila en un INSERT, que Postgres rechaza con "cannot affect row a
    second time" y tira el lote entero."""
    escribir = {}
    validos = [(str(l), e) for l, e in eventos if e.get('desde_ts')]
    for lead_id, nuevo in sorted(validos, key=lambda x: (x[0], x[1]['desde_ts'])):
        h = historias.setdefault(lead_id, [])
        fila = _fila_de_cambio(_vigente_en(h, nuevo['desde_ts']), nuevo)
        if fila is None:
            continue
        claves = [x['desde_ts'] for x in h]
        i = bisect.bisect_left(claves, fila['desde_ts'])
        if i < len(h) and h[i]['desde_ts'] == fila['desde_ts']:
            h[i] = fila
        else:
            h.insert(i, fila)
        escribir[(lead_id, fila['desde_ts'])] = fila
    return escribir

def _historias_de(cursor, subdomain, lead_ids):
    """{lead_id: [filas ordenadas]} de la tabla leads_cambios.

    Funciona con cursor comun o RealDictCursor: la consulta nombra las columnas
    y se arma el dict aca, asi la usan tanto el webhook como el dashboard."""
    if not lead_ids:
        return {}
    cols = ('lead_id', 'desde_ts') + CAMPOS_HISTORIA
    cursor.execute(
        f'SELECT {", ".join(cols)} FROM leads_cambios '
        'WHERE subdomain = %s AND lead_id = ANY(%s) ORDER BY lead_id, desde_ts',
        (subdomain, list(lead_ids)))
    historias = defaultdict(list)
    for r in cursor.fetchall():
        fila = dict(r) if isinstance(r, dict) else dict(zip(cols, r))
        historias[str(fila.pop('lead_id'))].append(fila)
    return dict(historias)

def _escribir_cambios(cursor, subdomain, cambios):
    if not cambios:
        return 0
    execute_values(
        cursor,
        'INSERT INTO leads_cambios (subdomain, lead_id, desde_ts, responsible_user_id, '
        'asesor_nombre, pipeline_id, status_id) VALUES %s '
        'ON CONFLICT (subdomain, lead_id, desde_ts) DO UPDATE SET '
        '    responsible_user_id = EXCLUDED.responsible_user_id, '
        '    asesor_nombre       = EXCLUDED.asesor_nombre, '
        '    pipeline_id         = EXCLUDED.pipeline_id, '
        '    status_id           = EXCLUDED.status_id',
        [(subdomain, lead_id, f['desde_ts'], f['responsible_user_id'],
          f['asesor_nombre'], f['pipeline_id'], f['status_id'])
         for (lead_id, _), f in cambios.items()])
    return len(cambios)

# ========================
# WEBHOOK
# ========================
# Cuantos webhooks pueden quedar esperando. Un payload ocupa unos KB, asi que
# 5.000 son decenas de MB. La rafaga mas grande medida (14/09, Ventas Directas)
# fueron ~7.800 eventos de Kommo en dos minutos, y de esos nos llegan solo los
# 5 tipos suscritos, a veces varios leads en un mismo POST.
#
# Subida a 30.000 (17/12): el 16/12 a las 23:00 Ventas Directas cambio ~14.000
# leads de una vez, la cola de 5.000 se lleno y se descartaron 18.905 eventos,
# tambien de las demas cuentas. En el pico hubo ~24.000 esperando; 30.000 lo
# cubre con margen. Con el plan de 2 GB entra holgado: el proceso usaba 456 MB.
COLA_WEBHOOKS_MAX = 30000

# Trabajadores que vacian la cola. Cada uno tiene una conexion abierta a
# Supabase todo el tiempo, asi que no conviene que sean muchos.
TRABAJADORES_WEBHOOK = 4

# Dos filas (22/12). El 16/12 y el 19/12 dos operaciones masivas (Ventas
# Directas, Ecoambiental: miles de leads cambiados de una vez) llenaron la
# fila unica y se perdieron mensajes de chat de las demas cuentas. Ahora:
#   prioritaria  mensajes entrantes y salientes, y conversaciones. Es lo que
#                mide el tablero; los trabajadores la vacian SIEMPRE primero y
#                una rafaga de leads no puede llenarla.
#   leads        lead actualizado y lo demas. Si una operacion masiva la
#                desborda, solo se pierden cambios de leads.
COLA_PRIORITARIA_MAX = 30000
_cola_prioritaria = queue.Queue(maxsize=COLA_PRIORITARIA_MAX)
_cola_webhooks = queue.Queue(maxsize=COLA_WEBHOOKS_MAX)
_trabajadores = []

# Avisos que solo traen cambio de etapa o de responsable: medido el 21/12, el
# 99 % y el 98 % llegan con un lead actualizado del mismo lead en menos de 5 s,
# y de ellos solo se guardaba una fila sin contenido. En la rafaga del 19/12
# eran la mitad de los avisos.
_PREFIJOS_PRIORITARIOS = ('message[', 'outgoing_message[', 'talk[')
_PREFIJOS_DUPLICADOS = ('leads[status]', 'leads[responsible]')

_RAIZ_AVISO = re.compile(r'^([a-z_]+)\[([a-z_]+)\]')

def _fila_de(data):
    """'prioritaria', 'leads' o None (ignorar) segun lo que trae el aviso.

    Se mira de que entidades habla (leads[update], message[add]...), no cada
    clave: un campo suelto que no conozcamos no cambia la decision."""
    raices = set()
    for k in data:
        m = _RAIZ_AVISO.match(k)
        if m and m.group(1) != 'account':
            raices.add(f'{m.group(1)}[{m.group(2)}]')
    if any(r.startswith(_PREFIJOS_PRIORITARIOS) for r in raices):
        return 'prioritaria'
    if raices and all(r in _PREFIJOS_DUPLICADOS for r in raices):
        return None
    return 'leads'

def _siguiente_webhook():
    """El proximo aviso a procesar y su fila: siempre primero los mensajes."""
    while True:
        try:
            return _cola_prioritaria, _cola_prioritaria.get_nowait()
        except queue.Empty:
            pass
        try:
            return _cola_webhooks, _cola_webhooks.get(timeout=0.2)
        except queue.Empty:
            continue
_trabajadores_lock = threading.Lock()
_trabajadores_pid = None

# Cuantas veces se reintenta un webhook cuya escritura fallo (revision del
# 26/09). Antes un fallo de la base perdia el evento en silencio y contaba
# como procesado. Reprocesar es seguro: todas las escrituras son upsert o
# ignoran duplicados, salvo la copia cruda en 'eventos', que puede quedar
# repetida y los backfills ya la leen de forma idempotente.
REINTENTOS_WEBHOOK = 3

def _trabajador_webhooks():
    _hilo_local.reusar = True
    while True:
        fila, (data, intentos) = _siguiente_webhook()
        try:
            _hilo_local.fallos = 0
            _procesar_webhook(data)
            if _hilo_local.fallos == 0:
                _CARGA['procesados_cola'] += 1
            elif intentos < REINTENTOS_WEBHOOK:
                # Espera creciente: si la base esta caida, reintentar enseguida
                # solo suma fallos. 5, 10 y 20 segundos.
                _CARGA['reintentos_cola'] += 1
                time.sleep(5 * 2 ** intentos)
                try:
                    fila.put_nowait((data, intentos + 1))
                except queue.Full:
                    _CARGA['perdidos_tras_reintentos'] += 1
            else:
                _CARGA['perdidos_tras_reintentos'] += 1
                print(f"❌ Webhook perdido tras {intentos} reintentos")
        except Exception as e:
            print(f"❌ Trabajador de webhooks: {e}")
        finally:
            fila.task_done()

def _asegurar_trabajadores():
    """Arranca los trabajadores la primera vez, DENTRO del proceso que atiende.

    No se arrancan al importar: si gunicorn cargara la app antes del fork
    (--preload), los hilos quedarian en el proceso padre y la cola no se
    vaciaria nunca. Por eso tambien se compara el pid. Y si alguno murio, se
    repone."""
    global _trabajadores_pid
    if _trabajadores_pid == os.getpid() and all(t.is_alive() for t in _trabajadores):
        return
    with _trabajadores_lock:
        if _trabajadores_pid != os.getpid():
            _trabajadores.clear()
            _trabajadores_pid = os.getpid()
        _trabajadores[:] = [t for t in _trabajadores if t.is_alive()]
        while len(_trabajadores) < TRABAJADORES_WEBHOOK:
            t = threading.Thread(target=_trabajador_webhooks, daemon=True,
                                 name=f'webhook-{len(_trabajadores)}')
            t.start()
            _trabajadores.append(t)

def _encolar_webhook(data):
    try:
        _asegurar_trabajadores()
        _asegurar_vigia()
        _asegurar_cartera()
    except RuntimeError as e:
        # Sin capacidad para crear un hilo. El evento igual queda en la cola:
        # lo toma el trabajador que siga vivo o el que se reponga despues.
        _CARGA['hilos_rechazados'] += 1
        print(f"❌ No se pudo arrancar un trabajador de webhooks: {e}")
    tipo = _fila_de(data)
    if tipo is None:
        _CARGA['ignorados_duplicados'] += 1
        return
    fila = _cola_prioritaria if tipo == 'prioritaria' else _cola_webhooks
    try:
        fila.put_nowait((data, 0))
    except queue.Full:
        # Se responde 200 igual: perder un evento es mucho mas barato que
        # perder la cuenta entera con el webhook apagado.
        _CARGA['descartados_prioritaria' if tipo == 'prioritaria' else 'descartados_cola_llena'] += 1
        print(f"❌ Cola de webhooks ({tipo}) llena, evento descartado")
        return
    n = fila.qsize()
    clave = 'cola_prioritaria_maxima' if tipo == 'prioritaria' else 'cola_maxima'
    if n > _CARGA[clave]:
        _CARGA[clave] = n
        _CARGA['cuando_' + clave] = datetime.utcnow().isoformat()

@atexit.register
def _vaciar_cola_al_salir():
    """En un deploy el proceso viejo recibe la orden de terminar y lo que quede
    en la cola se perderia. Se les dan unos segundos a los trabajadores."""
    # unfinished_tasks y no empty(): empty() da verdadero apenas un trabajador
    # retira el ultimo evento, aunque todavia lo este guardando, y el proceso
    # terminaba con esa escritura a medias (revision del 26/09).
    limite = time.monotonic() + 20
    while ((_cola_prioritaria.unfinished_tasks or _cola_webhooks.unfinished_tasks) and time.monotonic() < limite
           and any(t.is_alive() for t in _trabajadores)):
        time.sleep(0.2)

@app.route('/webhook', methods=['POST'])
def webhook():
    # Kommo apaga el webhook si en 2 horas recibe mas de 100 respuestas no
    # validas y la ultima tambien lo es. No valida es un codigo que no sea 2xx
    # O TARDAR MAS DE 2 SEGUNDOS (developers.kommo.com/docs/webhooks-general).
    #
    # Lo segundo es lo que apagaba Ventas Directas: nunca respondimos error,
    # tardabamos. Cada POST lanzaba un hilo sin limite y cada hilo abria tres o
    # cuatro conexiones a Supabase. El 09/09 un usuario movio 519 leads de
    # etapa en un minuto, se juntaron cientos de hilos peleando por la CPU, las
    # respuestas pasaron de 2 s y Kommo apago el webhook cuatro minutos
    # despues. Quedo apagado cinco dias.
    #
    # Ahora el POST solo se anota en una cola y se responde, sin tocar la base
    # ni crear hilos. La vacian unos pocos trabajadores fijos, cada uno con su
    # conexion. Una rafaga pasa a ser una fila de espera de un par de minutos
    # en vez de un webhook apagado.
    #
    # Y este endpoint NUNCA puede propagar una excepcion: 200 pase lo que pase.
    try:
        data = request.form.to_dict()
    except Exception as e:
        _CARGA['errores_body'] += 1
        print(f"❌ No se pudo leer el body del webhook: {e}")
        return jsonify({'status': 'ok'}), 200

    _encolar_webhook(data)

    # Pico de hilos del proceso. Con la cola deberia quedar fijo: si vuelve a
    # subir a cientos, algo esta creando hilos por evento otra vez.
    #
    # No se usa lock: son contadores de diagnostico y el costo de perder alguna
    # suma bajo carga es menor que el de agregar contencion al camino critico.
    hilos = threading.active_count()
    _CARGA['webhooks'] += 1
    if hilos > _CARGA['hilos_maximo']:
        _CARGA['hilos_maximo'] = hilos
        _CARGA['cuando_el_maximo'] = datetime.utcnow().isoformat()
    return jsonify({'status': 'ok'}), 200

def _procesar_webhook(data):
    try:
        subdomain = data.get('account[subdomain]', 'desconocido')
        algo_procesado = False

        idxs_msj = get_batch_indices(data, 'message[add]')
        for i in idxs_msj:
            algo_procesado = True
            guardar_evento(
                subdomain=subdomain,
                tipo_evento='mensaje',
                lead_id=data.get(f'message[add][{i}][element_id]'),
                timestamp=data.get(f'message[add][{i}][created_at]'),
                data=data
            )
        if idxs_msj:
            # Ademas del evento crudo, cada mensaje entrante va a su propia
            # fila para poder saber desde cuando espera el cliente.
            guardar_msjs_entrantes(subdomain, data)
            # Los entrantes son los unicos que traen chat_id y lead juntos: es
            # el puente para pegarle un lead a los salientes que no lo traen.
            guardar_conversaciones(subdomain, data)

        # Mensajes SALIENTES. Hasta ahora caian en 'desconocido' porque la clave
        # es 'outgoing_message[add]' y aca solo se buscaba 'message[add]'.
        idxs_sal = get_batch_indices(data, 'outgoing_message[add]')
        for i in idxs_sal:
            algo_procesado = True
            guardar_evento(
                subdomain=subdomain,
                tipo_evento='mensaje_saliente',
                lead_id=data.get(f'outgoing_message[add][{i}][element_id]'),
                timestamp=data.get(f'outgoing_message[add][{i}][created_at]'),
                data=data
            )
        if idxs_sal:
            guardar_msjs_salientes(subdomain, data)

        for i in get_batch_indices(data, 'leads[update]'):
            algo_procesado = True
            lead_id = data.get(f'leads[update][{i}][id]')
            guardar_evento(
                subdomain=subdomain,
                tipo_evento='lead_update',
                lead_id=lead_id,
                timestamp=data.get(f'leads[update][{i}][updated_at]'),
                data=data
            )
            # Calcular tiempo de respuesta del asesor
            prefix = f'leads[update][{i}]'
            campos = campos_de(subdomain)
            f_cliente = get_custom_field(data, prefix, campos['cliente'])
            f_asesor = get_custom_field(data, prefix, campos['asesor'])
            responsible_user_id = data.get(f'{prefix}[responsible_user_id]')
            evento_ts = data.get(f'{prefix}[updated_at]')
            lead_nombre = data.get(f'{prefix}[name]')
            status_id = data.get(f'{prefix}[status_id]')
            pipeline_id = data.get(f'{prefix}[pipeline_id]')
            # Solo en las cuentas que lo configuraron; en el resto queda None y
            # todo sigue midiendose por responsable como hasta ahora.
            asesor_nombre = get_custom_field_texto(data, prefix, campo_quien_atendio_de(subdomain))

            # Estado vigente del lead (para "no respondidos" / "trabajados hoy"),
            # se guarda siempre, sin importar quién escribió último.
            guardar_lead_estado(subdomain, lead_id, responsible_user_id, f_cliente, f_asesor,
                                evento_ts, lead_nombre, status_id, asesor_nombre, pipeline_id)

            if f_cliente and f_asesor and f_asesor > f_cliente:
                guardar_tiempo_respuesta(subdomain, lead_id, f_cliente, f_asesor,
                                         responsible_user_id, lead_nombre, asesor_nombre)

        for i in get_batch_indices(data, 'leads[status]'):
            algo_procesado = True
            guardar_evento(
                subdomain=subdomain,
                tipo_evento='lead_status',
                lead_id=data.get(f'leads[status][{i}][id]'),
                timestamp=data.get(f'leads[status][{i}][updated_at]'),
                data=data
            )

        for i in get_batch_indices(data, 'leads[responsible]'):
            algo_procesado = True
            guardar_evento(
                subdomain=subdomain,
                tipo_evento='lead_responsible',
                lead_id=data.get(f'leads[responsible][{i}][id]'),
                timestamp=data.get(f'leads[responsible][{i}][updated_at]'),
                data=data
            )

        # Conversaciones (add_talk / update_talk). No se guarda el crudo en
        # 'eventos': de estos solo importa abierta o cerrada, y son muchos
        # —cambian tambien al leer un mensaje—.
        if get_batch_indices(data, 'talk[add]') or get_batch_indices(data, 'talk[update]'):
            algo_procesado = True
            guardar_conversaciones_estado(subdomain, data)

        if not algo_procesado:
            # Se GUARDA, no solo se loguea. Antes se imprimian las dos primeras
            # claves y se descartaba el resto, asi que no habia forma de saber
            # que traian estos POST — y llegan a cientos por rafaga.
            #
            # Importa porque podrian ser los mensajes SALIENTES del asesor: el
            # dato que falta para medir bien el tiempo de respuesta y saber
            # quien contesto. Dimos por hecho que Kommo no los manda, pero eso
            # se concluyo mirando los eventos que si reconocemos. Si vienen bajo
            # una clave distinta, los estabamos tirando sin verlos.
            guardar_evento(
                subdomain=subdomain,
                tipo_evento='desconocido',
                lead_id=None,
                timestamp=None,
                data=data
            )
            # Patrones de clave (indices reemplazados por [n]) en vez de las dos
            # primeras: con dos claves no se distingue un tipo de evento de otro.
            patrones = sorted({re.sub(r'\[\d+\]', '[n]', k) for k in data})[:15]
            print(f"⚠️  Ignorado | {subdomain} | {patrones}")

    except Exception as e:
        # Tambien es un fallo de escritura: casi siempre es la conexion a la
        # base, que se abre fuera del try de cada guardar_*. Contarlo aca hace
        # que /health/carga lo vea y que el trabajador reintente el webhook.
        _fallo_escritura('webhook', e)

# ========================
# ENDPOINTS
# ========================
# Propuestas de diseño para mostrarle al cliente con nuestra URL y no con un
# link de claude.ai (12/10). Son paginas fijas con datos inventados: no leen
# la base ni muestran nada de ninguna cuenta, por eso no piden login.
PROPUESTAS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'propuestas')

@app.route('/propuesta')
def propuesta_supervisor():
    return send_from_directory(PROPUESTAS_DIR, 'supervisor.html')

@app.route('/')
@token_requerido
def home():
    conn = get_conn()
    try:
        c = conn.cursor()
        c.execute('SELECT subdomain, tipo_evento, COUNT(*) FROM eventos GROUP BY subdomain, tipo_evento')
        rows = c.fetchall()
        c.execute('SELECT COUNT(*) FROM eventos')
        total = c.fetchone()[0]
        resumen = {}
        for subdomain, tipo, count in rows:
            if subdomain not in resumen:
                resumen[subdomain] = {}
            resumen[subdomain][tipo] = count
        return jsonify({'total': total, 'por_cliente': resumen})
    finally:
        conn.close()

@app.route('/data')
@token_requerido
def ver_datos():
    subdomain = request.args.get('subdomain')
    tipo = request.args.get('tipo')
    lead = request.args.get('lead_id')

    conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        query = 'SELECT * FROM eventos WHERE 1=1'
        params = []
        if subdomain:
            query += ' AND subdomain = %s'
            params.append(subdomain)
        if tipo:
            query += ' AND tipo_evento = %s'
            params.append(tipo)
        if lead:
            query += ' AND lead_id = %s'
            params.append(lead)
        query += ' ORDER BY timestamp DESC LIMIT 50'
        c.execute(query, params)
        rows = [dict(r) for r in c.fetchall()]
        return jsonify(rows)
    finally:
        conn.close()

@app.route('/respuestas')
@token_requerido
def ver_respuestas():
    subdomain = request.args.get('subdomain')
    lead = request.args.get('lead_id')

    conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)

        # Resumen agregado por subdomain
        c.execute('''
            SELECT
                subdomain,
                COUNT(*) AS total_mediciones,
                ROUND(AVG(tiempo_respuesta_seg))       AS promedio_seg,
                ROUND(AVG(tiempo_respuesta_seg) / 60.0, 1) AS promedio_min,
                MIN(tiempo_respuesta_seg)              AS minimo_seg,
                MAX(tiempo_respuesta_seg)              AS maximo_seg
            FROM tiempos_respuesta
            GROUP BY subdomain
        ''')
        resumen = [dict(r) for r in c.fetchall()]

        # Detalle con filtros opcionales
        query = 'SELECT * FROM tiempos_respuesta WHERE 1=1'
        params = []
        if subdomain:
            query += ' AND subdomain = %s'
            params.append(subdomain)
        if lead:
            query += ' AND lead_id = %s'
            params.append(lead)
        query += ' ORDER BY f_ult_msj_asesor DESC LIMIT 100'
        c.execute(query, params)
        detalle = [dict(r) for r in c.fetchall()]
        for r in detalle:
            r['asesor'] = asesor_de_registro(r)

        return jsonify({'resumen': resumen, 'detalle': detalle})
    finally:
        conn.close()

@app.route('/backfill')
@token_requerido
def backfill():
    offset    = int(request.args.get('offset', 0))
    subdomain = request.args.get('subdomain')
    limit     = 300

    conn = get_conn()
    try:
        read_c  = conn.cursor(cursor_factory=RealDictCursor)
        write_c = conn.cursor()

        if subdomain:
            read_c.execute(
                "SELECT subdomain, lead_id, raw_data FROM eventos WHERE tipo_evento = 'lead_update' AND subdomain = %s ORDER BY id DESC LIMIT %s OFFSET %s",
                (subdomain, limit, offset)
            )
        else:
            read_c.execute(
                "SELECT subdomain, lead_id, raw_data FROM eventos WHERE tipo_evento = 'lead_update' ORDER BY id DESC LIMIT %s OFFSET %s",
                (limit, offset)
            )
        rows = read_c.fetchall()

        procesados = 0
        insertados = 0
        errores    = 0

        for row in rows:
            procesados += 1
            try:
                if not row['raw_data']:
                    continue
                data      = json.loads(row['raw_data'])
                prefix    = prefix_de_lead(data, row['lead_id'])
                if prefix is None:
                    errores += 1
                    print(f"⚠️ Backfill: lead {row['lead_id']} no está en su propio raw_data")
                    continue
                campos    = campos_de(row['subdomain'])
                f_cliente = get_custom_field(data, prefix, campos['cliente'])
                f_asesor  = get_custom_field(data, prefix, campos['asesor'])
                responsible_user_id = data.get(f'{prefix}[responsible_user_id]')
                evento_ts = data.get(f'{prefix}[updated_at]')
                lead_nombre = data.get(f'{prefix}[name]')
                status_id = data.get(f'{prefix}[status_id]')
                pipeline_id = data.get(f'{prefix}[pipeline_id]')
                asesor_nombre = get_custom_field_texto(data, prefix, campo_quien_atendio_de(row['subdomain']))

                if evento_ts:
                    write_c.execute('''
                        INSERT INTO leads_estado
                            (subdomain, lead_id, responsible_user_id, f_ult_msj_cliente, f_ult_msj_asesor, evento_ts, actualizado_at, lead_nombre, status_id, asesor_nombre, pipeline_id)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (subdomain, lead_id) DO UPDATE SET
                            responsible_user_id = COALESCE(EXCLUDED.responsible_user_id, leads_estado.responsible_user_id),
                            f_ult_msj_cliente   = COALESCE(EXCLUDED.f_ult_msj_cliente,   leads_estado.f_ult_msj_cliente),
                            f_ult_msj_asesor    = COALESCE(EXCLUDED.f_ult_msj_asesor,    leads_estado.f_ult_msj_asesor),
                            evento_ts           = EXCLUDED.evento_ts,
                            actualizado_at      = EXCLUDED.actualizado_at,
                            lead_nombre         = COALESCE(EXCLUDED.lead_nombre,         leads_estado.lead_nombre),
                            status_id           = COALESCE(EXCLUDED.status_id,           leads_estado.status_id),
                            asesor_nombre       = COALESCE(EXCLUDED.asesor_nombre,       leads_estado.asesor_nombre),
                            pipeline_id         = COALESCE(EXCLUDED.pipeline_id,         leads_estado.pipeline_id)
                        WHERE EXCLUDED.evento_ts >= leads_estado.evento_ts
                    ''', (
                        row['subdomain'], row['lead_id'], responsible_user_id,
                        f_cliente, f_asesor, int(evento_ts), datetime.now().isoformat(), lead_nombre, status_id, asesor_nombre, pipeline_id
                    ))

                if f_cliente and f_asesor and f_asesor > f_cliente:
                    write_c.execute('''
                        INSERT INTO tiempos_respuesta
                            (subdomain, lead_id, f_ult_msj_cliente, f_ult_msj_asesor, tiempo_respuesta_seg, capturado_at, responsible_user_id, lead_nombre, asesor_nombre)
                        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (subdomain, lead_id, f_ult_msj_asesor)
                        DO UPDATE SET responsible_user_id = EXCLUDED.responsible_user_id,
                                      lead_nombre   = EXCLUDED.lead_nombre,
                                      asesor_nombre = COALESCE(EXCLUDED.asesor_nombre, tiempos_respuesta.asesor_nombre)
                    ''', (
                        row['subdomain'], row['lead_id'],
                        f_cliente, f_asesor, f_asesor - f_cliente,
                        datetime.now().isoformat(), responsible_user_id, lead_nombre, asesor_nombre
                    ))
                    if write_c.rowcount > 0:
                        insertados += 1
            except Exception as e:
                errores += 1
                print(f"⚠️ Backfill skip lead {row.get('lead_id')}: {e}")
                continue

        conn.commit()
        hay_mas = len(rows) == limit
        return jsonify({
            'offset': offset,
            'procesados': procesados,
            'insertados': insertados,
            'errores': errores,
            # El subdomain TIENE que viajar en 'siguiente'. Sin el, quien siga
            # la paginacion arranca filtrando una cuenta y desde la segunda
            # pagina pasa a recorrer las seis, con los offsets contra una lista
            # distinta: no se rompe nada —el backfill es idempotente— pero
            # nunca termina de cubrir la cuenta que se pidio y no hay forma de
            # notarlo desde afuera. /backfill-mensajes ya lo hacia bien.
            'siguiente': (f'/backfill?offset={offset + limit}'
                          + (f'&subdomain={subdomain}' if subdomain else '')) if hay_mas else None,
            'subdomain': subdomain,
            'listo': not hay_mas
        })
    except Exception as e:
        return jsonify({'error': str(e)}), 500
    finally:
        conn.close()

# SQL que recalcula, para cada respuesta del asesor, cuando empezo REALMENTE a
# esperar el cliente: el primer mensaje suyo posterior a la respuesta anterior
# del asesor en ese lead. Es re-ejecutable (idempotente) y solo toca filas que
# tengan mensajes guardados; el resto queda en NULL y cae al valor viejo.
#
# La ventana se acota contra f_ult_msj_asesor, NO contra f_ult_msj_cliente:
# f_ult_msj_cliente lo escribe una automatizacion de Kommo y no coincide al
# segundo con el created_at real del mensaje. Acotar por ahi descartaba
# mensajes validos por unos segundos de deriva entre los dos relojes
# (cobertura medida: 11% con esa condicion contra ~29% sin ella).
SQL_RECALCULAR_PRIMER_MSJ = '''
    UPDATE tiempos_respuesta t
    SET f_primer_msj_cliente = (
        SELECT MIN(m.ts)
        FROM mensajes_cliente m
        WHERE m.subdomain = t.subdomain
          AND m.lead_id   = t.lead_id
          AND m.ts        < t.f_ult_msj_asesor
          AND m.ts        > t.f_ult_msj_asesor - %s
          AND m.ts        > COALESCE((
                SELECT MAX(t2.f_ult_msj_asesor)
                FROM tiempos_respuesta t2
                WHERE t2.subdomain        = t.subdomain
                  AND t2.lead_id          = t.lead_id
                  AND t2.f_ult_msj_asesor < t.f_ult_msj_asesor
              ), 0)
    )
    WHERE t.subdomain = %s
      AND t.f_ult_msj_cliente IS NOT NULL
'''

@app.route('/backfill-mensajes')
@token_requerido
def backfill_mensajes():
    """Puebla 'mensajes_cliente' con los mensajes entrantes que ya estan
    guardados dentro del JSON de 'eventos', y recalcula f_primer_msj_cliente.

    Esto es lo que hace RETROACTIVO el arreglo de la metrica: sin esto, solo
    los mensajes que lleguen de ahora en adelante tendrian la espera bien
    medida. Paginado igual que /backfill.

    Cada llamada procesa lo que alcance en PRESUPUESTO_SEG y devuelve en
    'siguiente' donde continuar. Sin ese limite haria falta una llamada por
    cada 500 eventos, y hay decenas de miles.

    Con ?recalcular=1 (o al terminar la ultima pagina) corre el UPDATE que
    recalcula el inicio de la espera. Ese paso es idempotente."""
    subdomain = request.args.get('subdomain', '').strip()
    if subdomain not in PULSE_CONFIG:
        return jsonify({'error': 'subdomain invalido', 'validos': list(PULSE_CONFIG)}), 400
    try:
        offset = int(request.args.get('offset', 0))
    except ValueError:
        offset = 0
    limit = 500
    # Por debajo del timeout tipico de un cliente HTTP (60s), para que la
    # respuesta llegue en vez de cortarse a mitad.
    PRESUPUESTO_SEG = 45

    conn = get_conn()
    try:
        read_c  = conn.cursor(cursor_factory=RealDictCursor)
        write_c = conn.cursor()

        arranque  = time.monotonic()
        guardados = 0
        errores   = 0
        leidos    = 0
        chats_vistos = 0
        hay_mas   = True
        while hay_mas and time.monotonic() - arranque < PRESUPUESTO_SEG:
            read_c.execute(
                "SELECT raw_data FROM eventos "
                "WHERE subdomain = %s AND tipo_evento = 'mensaje' "
                "ORDER BY id DESC LIMIT %s OFFSET %s",
                (subdomain, limit, offset)
            )
            rows = read_c.fetchall()
            # Acumular toda la pagina y hacer UN solo insert: un round-trip por
            # evento contra Supabase daba ~30 mensajes/seg, inviable para las
            # decenas de miles de eventos que hay.
            filas = set()
            chats = {}
            for row in rows:
                if not row['raw_data']:
                    continue
                try:
                    payload = json.loads(row['raw_data'])
                    filas |= msjs_entrantes(payload)
                    # Mismo parseo, dos usos: de aca sale el puente chat -> lead
                    # que necesitan los salientes que no traen el lead adentro.
                    chats.update(chats_de_entrantes(payload))
                except Exception as e:
                    errores += 1
                    print(f"⚠️ Backfill mensajes: {e}")
            guardados += insertar_msjs_cliente(write_c, subdomain, filas)
            chats_vistos += insertar_conversaciones(write_c, subdomain, chats)
            leidos  += len(rows)
            offset  += len(rows)
            hay_mas  = len(rows) == limit

        recalculado = None
        if not hay_mas or request.args.get('recalcular') == '1':
            write_c.execute(SQL_RECALCULAR_PRIMER_MSJ, (GAP_REACTIVACION_SEG, subdomain))
            recalculado = write_c.rowcount
        conn.commit()

        read_c.execute(
            'SELECT COUNT(*) AS total FROM mensajes_cliente WHERE subdomain = %s',
            (subdomain,)
        )
        total_msjs = read_c.fetchone()['total']
        read_c.execute(
            '''SELECT COUNT(*) AS total,
                      COUNT(f_primer_msj_cliente) AS con_inicio_real
               FROM tiempos_respuesta WHERE subdomain = %s''',
            (subdomain,)
        )
        cob = read_c.fetchone()

        return jsonify({
            'offset':                  offset,
            'eventos_procesados':      leidos,
            'segundos':                round(time.monotonic() - arranque, 1),
            'mensajes_encontrados':    guardados,
            'chats_mapeados':          chats_vistos,
            'errores':                 errores,
            'total_mensajes_cliente':  total_msjs,
            'filas_recalculadas':      recalculado,
            'tiempos_respuesta_total': cob['total'],
            'con_inicio_real':         cob['con_inicio_real'],
            'pct_cobertura':           round(cob['con_inicio_real'] / cob['total'] * 100, 1) if cob['total'] else 0,
            # offset ya viene avanzado por el loop; sumarle limit saltearia
            # una pagina entera de eventos sin procesar.
            'siguiente': (f'/backfill-mensajes?subdomain={subdomain}&offset={offset}'
                          if hay_mas else None),
            'listo': not hay_mas,
        })
    except Exception as e:
        conn.rollback()
        return jsonify({'error': str(e)}), 500
    finally:
        conn.close()

@app.route('/backfill-salientes')
@token_requerido
def backfill_salientes():
    """Puebla 'mensajes_asesor' con los salientes que ya estan guardados dentro
    del JSON de 'eventos' con tipo_evento='desconocido'.

    Son los que llegaron ANTES de que el webhook supiera reconocerlos: cayeron
    en el cajon de "no reconocido" pero con el payload entero, asi que se
    recuperan sin pedirle nada a Kommo.

    Correr PRIMERO /backfill-mensajes: de ahi sale el mapa chat -> lead que
    necesitan los salientes que no traen el lead adentro (1 de cada 4). Si se
    corre al reves, esos quedan sin lead hasta que se vuelva a pasar.

    Paginado igual que /backfill-mensajes: cada llamada hace lo que alcanza en
    PRESUPUESTO_SEG y devuelve en 'siguiente' donde continuar."""
    subdomain = request.args.get('subdomain', '').strip()
    if subdomain not in PULSE_CONFIG:
        return jsonify({'error': 'subdomain invalido', 'validos': list(PULSE_CONFIG)}), 400
    try:
        offset = int(request.args.get('offset', 0))
    except ValueError:
        offset = 0
    limit = 500
    PRESUPUESTO_SEG = 45

    # Por defecto solo el cajon viejo: lo que llega de ahora en adelante se
    # guarda como 'mensaje_saliente' y ya se inserto en vivo, asi que releerlo
    # es trabajo al pedo y ese conjunto crece todos los dias.
    #
    # Con ?incluir_vivos=1 se leen tambien esos. Sirve cuando cambia el parseo
    # y hay que corregir hacia atras lo ya guardado: paso con el nombre del
    # autor, que se guardaba con el &amp; de Kommo sin desescapar.
    tipos = ['desconocido']
    if request.args.get('incluir_vivos') == '1':
        tipos.append('mensaje_saliente')

    conn = get_conn()
    try:
        read_c  = conn.cursor(cursor_factory=RealDictCursor)
        write_c = conn.cursor()

        arranque  = time.monotonic()
        guardados = 0
        errores   = 0
        leidos    = 0
        hay_mas   = True
        while hay_mas and time.monotonic() - arranque < PRESUPUESTO_SEG:
            read_c.execute(
                "SELECT raw_data FROM eventos "
                "WHERE subdomain = %s AND tipo_evento = ANY(%s) "
                "AND raw_data LIKE %s "
                "ORDER BY id DESC LIMIT %s OFFSET %s",
                (subdomain, tipos, '%outgoing_message[add]%', limit, offset)
            )
            rows = read_c.fetchall()
            filas = []
            for row in rows:
                if not row['raw_data']:
                    continue
                try:
                    filas.extend(msjs_salientes(json.loads(row['raw_data'])))
                except Exception as e:
                    errores += 1
                    print(f"⚠️ Backfill salientes: {e}")
            guardados += insertar_msjs_asesor(write_c, subdomain, filas)
            leidos  += len(rows)
            offset  += len(rows)
            hay_mas  = len(rows) == limit

        completados = None
        if not hay_mas or request.args.get('completar') == '1':
            write_c.execute(SQL_COMPLETAR_LEAD_SALIENTE, (subdomain,))
            completados = write_c.rowcount
        conn.commit()

        read_c.execute(
            '''SELECT COUNT(*) AS total,
                      COUNT(lead_id) AS con_lead,
                      MIN(ts) AS desde, MAX(ts) AS hasta
                 FROM mensajes_asesor WHERE subdomain = %s''',
            (subdomain,)
        )
        cob = read_c.fetchone()
        # Quien manda los salientes. Es el dato que falta para decidir la regla
        # de bot vs persona, y conviene mirarlo sobre el total y no sobre una
        # muestra: 'WhatsApp Business' con user_id 0 puede ser el asesor
        # contestando desde la app.
        read_c.execute(
            '''SELECT autor_nombre, author_type, user_id, COUNT(*) AS n
                 FROM mensajes_asesor WHERE subdomain = %s
                GROUP BY autor_nombre, author_type, user_id
                ORDER BY n DESC LIMIT 25''',
            (subdomain,)
        )
        autores = [dict(r) for r in read_c.fetchall()]

        tz = PULSE_CONFIG.get(subdomain, {}).get('tz_offset', 0)
        def local(ts):
            if not ts:
                return None
            return (datetime.utcfromtimestamp(int(ts))
                    + timedelta(hours=tz)).strftime('%d/%m/%Y %H:%M')

        return jsonify({
            'offset':               offset,
            'eventos_procesados':   leidos,
            'segundos':             round(time.monotonic() - arranque, 1),
            'salientes_guardados':  guardados,
            'errores':              errores,
            'total_en_tabla':       cob['total'],
            'con_lead':             cob['con_lead'],
            'sin_lead':             cob['total'] - cob['con_lead'],
            'pct_con_lead':         round(cob['con_lead'] / cob['total'] * 100, 1) if cob['total'] else 0,
            'lead_completados_ahora': completados,
            'ventana':              {'desde': local(cob['desde']), 'hasta': local(cob['hasta'])},
            'quien_los_manda':      autores,
            # El flag viaja en 'siguiente': si se pierde, la segunda pagina deja
            # de leer los vivos y la reparacion queda a medias sin avisar. Es el
            # mismo error que tenia /backfill con el subdomain.
            'siguiente': (f'/backfill-salientes?subdomain={subdomain}&offset={offset}'
                          + ('&incluir_vivos=1' if 'mensaje_saliente' in tipos else '')
                          if hay_mas else None),
            'listo': not hay_mas,
        })
    except Exception as e:
        conn.rollback()
        return jsonify({'error': str(e)}), 500
    finally:
        conn.close()

@app.route('/backfill-embudo')
@token_requerido
def backfill_embudo():
    """Completa leads_estado.pipeline_id desde el JSON de 'eventos'.

    El embudo llegaba en el 100% de los lead_update desde siempre y se tiraba;
    recien ahora se guarda. Sin este backfill el filtro por embudo solo veria
    los leads que se movieron despues del deploy, o sea casi ninguno.

    Solo toca pipeline_id, y solo donde esta vacio. Eso lo hace idempotente y
    ademas resuelve el orden: se lee de lo mas nuevo a lo mas viejo, asi que el
    primer valor que se escribe es el mas reciente y las paginas siguientes ya
    no lo pisan.

    A diferencia de /backfill, este no recalcula tiempos de respuesta ni toca
    ninguna otra columna: es una pasada liviana para una sola cosa."""
    subdomain = request.args.get('subdomain', '').strip()
    if subdomain not in PULSE_CONFIG:
        return jsonify({'error': 'subdomain invalido', 'validos': list(PULSE_CONFIG)}), 400
    try:
        offset = int(request.args.get('offset', 0))
    except ValueError:
        offset = 0
    limit = 1000
    PRESUPUESTO_SEG = 45

    conn = get_conn()
    try:
        read_c  = conn.cursor(cursor_factory=RealDictCursor)
        write_c = conn.cursor()

        arranque = time.monotonic()
        leidos = errores = 0
        hay_mas = True
        # Cuantos habia ANTES, para poder decir cuantos se completaron en esta
        # corrida. No se usa cursor.rowcount: execute_values parte el INSERT en
        # paginas internas y rowcount refleja solo la ultima, asi que el numero
        # sale mucho mas chico que la realidad.
        read_c.execute('SELECT COUNT(pipeline_id) AS n FROM leads_estado '
                       'WHERE subdomain = %s', (subdomain,))
        antes = read_c.fetchone()['n']
        while hay_mas and time.monotonic() - arranque < PRESUPUESTO_SEG:
            read_c.execute(
                "SELECT lead_id, raw_data FROM eventos "
                "WHERE subdomain = %s AND tipo_evento = 'lead_update' "
                "ORDER BY id DESC LIMIT %s OFFSET %s",
                (subdomain, limit, offset))
            rows = read_c.fetchall()

            # Un lead puede aparecer muchas veces en la pagina; alcanza con el
            # primero, que por el ORDER BY id DESC es el mas reciente.
            pares = {}
            for row in rows:
                if not row['raw_data'] or row['lead_id'] in pares:
                    continue
                try:
                    data = json.loads(row['raw_data'])
                    prefix = prefix_de_lead(data, row['lead_id'])
                    if prefix is None:
                        continue
                    pid = data.get(f'{prefix}[pipeline_id]')
                    if pid:
                        pares[row['lead_id']] = int(pid)
                except Exception as e:
                    errores += 1
                    print(f'⚠️ Backfill embudo: {e}')

            if pares:
                execute_values(
                    write_c,
                    'UPDATE leads_estado le SET pipeline_id = v.pid '
                    'FROM (VALUES %s) AS v(sub, lead_id, pid) '
                    'WHERE le.subdomain = v.sub AND le.lead_id = v.lead_id '
                    '  AND le.pipeline_id IS NULL',
                    [(subdomain, lid, pid) for lid, pid in pares.items()],
                    template='(%s, %s, %s::bigint)')

            leidos  += len(rows)
            offset  += len(rows)
            hay_mas  = len(rows) == limit
        conn.commit()

        read_c.execute(
            'SELECT COUNT(*) AS total, COUNT(pipeline_id) AS con_embudo '
            'FROM leads_estado WHERE subdomain = %s', (subdomain,))
        cob = read_c.fetchone()
        read_c.execute(
            'SELECT pipeline_id, COUNT(*) AS leads FROM leads_estado '
            'WHERE subdomain = %s AND pipeline_id IS NOT NULL '
            'GROUP BY pipeline_id ORDER BY leads DESC LIMIT 30', (subdomain,))
        por_embudo = [
            {'pipeline_id': r['pipeline_id'],
             'nombre': nombre_embudo(subdomain, r['pipeline_id']),
             'leads': r['leads']}
            for r in read_c.fetchall()
        ]

        return jsonify({
            'offset':            offset,
            'eventos_leidos':    leidos,
            'segundos':          round(time.monotonic() - arranque, 1),
            'leads_completados': cob['con_embudo'] - antes,
            'errores':           errores,
            'leads_totales':     cob['total'],
            'con_embudo':        cob['con_embudo'],
            'pct':               round(cob['con_embudo'] / cob['total'] * 100, 1) if cob['total'] else 0,
            'por_embudo':        por_embudo,
            'siguiente': (f'/backfill-embudo?subdomain={subdomain}&offset={offset}'
                          if hay_mas else None),
            'listo': not hay_mas,
        })
    except Exception as e:
        conn.rollback()
        return jsonify({'error': str(e)}), 500
    finally:
        conn.close()

def _resumen_historia(cursor, subdomain):
    """Cuantos leads tienen historia y cuantos cambiaron de cada cosa. Es lo que
    dice cuanto se mueven los numeros del periodo al atribuir con la historia:
    un lead que nunca cambio da lo mismo con el metodo viejo que con este."""
    cursor.execute('''
        SELECT COUNT(*)::bigint                            AS leads,
               COALESCE(SUM(filas), 0)::bigint             AS filas,
               COUNT(*) FILTER (WHERE n_asesor > 1)        AS cambiaron_asesor,
               COUNT(*) FILTER (WHERE n_responsable > 1)   AS cambiaron_responsable,
               COUNT(*) FILTER (WHERE n_embudo > 1)        AS cambiaron_embudo,
               COUNT(*) FILTER (WHERE n_etapa > 1)         AS cambiaron_etapa
          FROM (SELECT lead_id,
                       COUNT(*)                            AS filas,
                       COUNT(DISTINCT asesor_nombre)       AS n_asesor,
                       COUNT(DISTINCT responsible_user_id) AS n_responsable,
                       COUNT(DISTINCT pipeline_id)         AS n_embudo,
                       COUNT(DISTINCT pipeline_id::text || ':' || status_id::text) AS n_etapa
                  FROM leads_cambios
                 WHERE subdomain = %s
                 GROUP BY lead_id) x
    ''', (subdomain,))
    return dict(cursor.fetchone())

@app.route('/backfill-cambios')
@token_requerido
def backfill_cambios():
    """Reconstruye la historia de cada lead (leads_cambios) desde 'eventos'.

    Cada lead_update que llego de Kommo esta guardado entero, con el
    responsable, el campo Asesor, el embudo y la etapa de ESE momento. Leidos en
    orden salen los cambios, sin pedirle nada a la API.

    Hay que correrlo ANTES de cualquier limpieza de 'eventos': esos crudos son
    la unica copia de la historia anterior a este deploy.

    Se puede correr con el webhook andando y se puede repetir: cada evento se
    compara contra lo que valia en su momento (ver _cambios_nuevos), asi que un
    evento ya registrado no escribe nada y uno viejo se ubica antes de las filas
    que el webhook ya haya escrito.

    Pagina por id y no por OFFSET: 'eventos' tiene millones de filas y un
    OFFSET grande obliga a recorrer todas las anteriores en cada pagina."""
    subdomain = request.args.get('subdomain', '').strip()
    if subdomain not in PULSE_CONFIG:
        return jsonify({'error': 'subdomain invalido', 'validos': list(PULSE_CONFIG)}), 400
    try:
        desde_id = int(request.args.get('desde_id', 0))
    except ValueError:
        desde_id = 0
    limit = 1000
    PRESUPUESTO_SEG = 45

    conn = get_conn()
    try:
        read_c  = conn.cursor(cursor_factory=RealDictCursor)
        write_c = conn.cursor()

        arranque = time.monotonic()
        leidos = escritos = errores = 0
        hay_mas = True
        while hay_mas and time.monotonic() - arranque < PRESUPUESTO_SEG:
            read_c.execute(
                "SELECT id, lead_id, raw_data FROM eventos "
                "WHERE subdomain = %s AND tipo_evento = 'lead_update' AND id > %s "
                "ORDER BY id LIMIT %s",
                (subdomain, desde_id, limit))
            rows = read_c.fetchall()

            eventos = []
            for row in rows:
                if not row['raw_data'] or not row['lead_id']:
                    continue
                try:
                    data = json.loads(row['raw_data'])
                    prefix = prefix_de_lead(data, row['lead_id'])
                    if prefix is None:
                        continue
                    eventos.append((str(row['lead_id']),
                                    _estado_de_evento(data, prefix, subdomain)))
                except Exception as e:
                    errores += 1
                    print(f'⚠️ Backfill cambios: {e}')

            if eventos:
                historias = _historias_de(read_c, subdomain, {l for l, _ in eventos})
                escritos += _escribir_cambios(write_c, subdomain,
                                              _cambios_nuevos(historias, eventos))
                # Commit por pagina: si la llamada se corta, lo hecho queda y
                # la siguiente sigue desde 'desde_id' sin repetir trabajo.
                conn.commit()

            leidos += len(rows)
            if rows:
                desde_id = rows[-1]['id']
            hay_mas = len(rows) == limit
        conn.commit()

        return jsonify({
            'desde_id':        desde_id,
            'eventos_leidos':  leidos,
            'filas_escritas':  escritos,
            'errores':         errores,
            'segundos':        round(time.monotonic() - arranque, 1),
            'historia':        _resumen_historia(read_c, subdomain),
            'siguiente': (f'/backfill-cambios?subdomain={subdomain}&desde_id={desde_id}'
                          if hay_mas else None),
            'listo': not hay_mas,
        })
    except Exception as e:
        conn.rollback()
        return jsonify({'error': str(e)}), 500
    finally:
        conn.close()

@app.route('/cargar-mensajes', methods=['POST'])
@token_requerido
def cargar_mensajes():
    """Carga mensajes recuperados del registro de eventos de Kommo.

    Lo llama scripts/rellenar_huecos.py para las ventanas en que no se guardo
    nada: el 31/08-02/09 la base estuvo en solo lectura 43 horas, y en esos
    dias hubo leads respondidos que siguen figurando "sin responder" porque la
    respuesta nunca se guardo.

    NUNCA pisa lo que trajo el webhook: si el mensaje ya existe (mismo id para
    los salientes, mismo lead y segundo para los entrantes) se deja como esta.
    El id del registro es el mismo que el del webhook —verificado el 01/10—,
    asi que no hay duplicados.

    El autor lo decide el servidor (_autor_de_registro), no el script.

    Despues de cargar se borran las caches de la cuenta: la de turnos se
    invalida por el ultimo mensaje, y estos son mensajes viejos que no lo
    cambian."""
    datos = request.get_json(silent=True) or {}
    subdomain = str(datos.get('subdomain') or '').strip()
    if subdomain not in PULSE_CONFIG:
        return jsonify({'error': 'subdomain invalido', 'validos': list(PULSE_CONFIG)}), 400
    entrantes = datos.get('entrantes') or []
    salientes = datos.get('salientes') or []
    if not isinstance(entrantes, list) or not isinstance(salientes, list) \
            or len(entrantes) > 5000 or len(salientes) > 5000:
        return jsonify({'error': 'entrantes y salientes: listas de hasta 5000'}), 400

    filas_ent, filas_sal, invalidas = {}, {}, 0
    for m in entrantes:
        try:
            lead, ts = str(int(m['lead_id'])), int(m['ts'])
            mid = (str(m.get('msg_id') or '').strip()[:120]) or None
            filas_ent[(lead, ts)] = (subdomain, lead, ts, mid)
        except (KeyError, TypeError, ValueError):
            invalidas += 1
    desconocidos = 0
    for m in salientes:
        try:
            msg_id = str(m['msg_id']).strip()[:120]
            if not msg_id:
                raise ValueError('msg_id')
            uid = int(m.get('user_id') or 0)
            origin = (str(m.get('origin') or '').strip()[:40]) or None
            autor = _autor_de_registro(uid, origin)
            desconocidos += autor == AUTOR_DESCONOCIDO
            talk = m.get('talk_id')
            filas_sal[msg_id] = (subdomain, msg_id, str(int(m['lead_id'])), int(m['ts']), uid,
                                 autor, 'registro_kommo', None,
                                 str(int(talk)) if talk not in (None, '') else None, origin)
        except (KeyError, TypeError, ValueError):
            invalidas += 1

    conn = get_conn()
    try:
        c = conn.cursor()
        nuevos_ent = nuevos_sal = 0
        if filas_ent:
            # Un mensaje que ya estaba solo recibe el id si le faltaba: nunca
            # se pisa nada. xmax = 0 distingue los insertados de los completados.
            res = execute_values(
                c, 'INSERT INTO mensajes_cliente (subdomain, lead_id, ts, msg_id) VALUES %s '
                   'ON CONFLICT (subdomain, lead_id, ts) DO UPDATE '
                   'SET msg_id = EXCLUDED.msg_id '
                   'WHERE mensajes_cliente.msg_id IS NULL AND EXCLUDED.msg_id IS NOT NULL '
                   'RETURNING (xmax = 0)',
                list(filas_ent.values()), fetch=True)
            nuevos_ent = sum(1 for (insertado,) in res if insertado)
        if filas_sal:
            nuevos_sal = len(execute_values(
                c, 'INSERT INTO mensajes_asesor (subdomain, msg_id, lead_id, ts, user_id, '
                   'autor_nombre, author_type, chat_id, talk_id, origin) VALUES %s '
                   'ON CONFLICT DO NOTHING RETURNING 1',
                list(filas_sal.values()), fetch=True))
        conn.commit()
    except Exception as e:
        conn.rollback()
        return jsonify({'error': str(e)}), 500
    finally:
        conn.close()

    for cache in (_turnos_cache, _dias_parciales_cache, _fecha_min_cache):
        cache.pop(subdomain, None)
    return jsonify({
        'entrantes_recibidos': len(entrantes), 'entrantes_nuevos': nuevos_ent,
        'salientes_recibidos': len(salientes), 'salientes_nuevos': nuevos_sal,
        'salientes_autor_desconocido': desconocidos, 'invalidos': invalidas,
    })

@app.route('/cargar-conversaciones', methods=['POST'])
@token_requerido
def cargar_conversaciones():
    """Carga el estado de conversaciones traido de la API de Kommo.

    Lo llama scripts/bajar_conversaciones.py. Hace falta una vez por cuenta:
    los eventos add_talk / update_talk llegan recien desde que se suscribe el
    webhook, y una conversacion cerrada antes no vuelve a avisar.

    Mismo upsert que el webhook: un dato mas viejo no pisa uno mas nuevo, asi
    que se puede repetir sin miedo."""
    datos = request.get_json(silent=True) or {}
    subdomain = str(datos.get('subdomain') or '').strip()
    if subdomain not in PULSE_CONFIG:
        return jsonify({'error': 'subdomain invalido', 'validos': list(PULSE_CONFIG)}), 400
    crudas = datos.get('conversaciones')
    if not isinstance(crudas, list) or len(crudas) > 5000:
        return jsonify({'error': 'conversaciones tiene que ser una lista de hasta 5000'}), 400

    filas, invalidas = [], 0
    for c in crudas:
        try:
            # Estricto con abierta: "false" como texto seria True con bool().
            if c['abierta'] not in (True, False):
                raise ValueError('abierta')
            filas.append({
                'talk_id':        int(c['talk_id']),
                'lead_id':        str(int(c['lead_id'])),
                'abierta':        c['abierta'],
                'creada_ts':      int(c['creada_ts']) if c.get('creada_ts') is not None else None,
                'actualizada_ts': int(c['actualizada_ts']),
            })
        except (KeyError, TypeError, ValueError):
            invalidas += 1

    conn = get_conn()
    try:
        cur = conn.cursor()
        guardadas = insertar_conversaciones_estado(cur, subdomain, filas)
        conn.commit()
    except Exception as e:
        conn.rollback()
        return jsonify({'error': str(e)}), 500
    finally:
        conn.close()
    return jsonify({'recibidas': len(crudas), 'guardadas': guardadas, 'invalidas': invalidas})

def _memoria_mb():
    """RSS actual y pico del proceso, en MB, leidos de /proc (Linux, Render).
    En otro sistema devuelve None en vez de fallar."""
    fuera = {'memoria_mb': None, 'memoria_pico_mb': None}
    try:
        with open('/proc/self/status') as f:
            for linea in f:
                if linea.startswith('VmRSS:'):
                    fuera['memoria_mb'] = round(int(linea.split()[1]) / 1024)
                elif linea.startswith('VmHWM:'):
                    fuera['memoria_pico_mb'] = round(int(linea.split()[1]) / 1024)
    except OSError:
        pass
    return fuera

# Cualquier error no previsto en los pedidos del tablero sale como JSON, nunca
# como la pagina de error de Flask (27/10). El tablero lee JSON: con una pagina
# HTML mostraba "Unexpected token '<'" o, en el refresco de las tarjetas, no
# mostraba nada y los numeros quedaban viejos sin aviso. La pagina misma
# (/pulse) y el resto de las rutas siguen con su manejo normal.
from werkzeug.exceptions import HTTPException

@app.errorhandler(Exception)
def _error_no_previsto(e):
    if isinstance(e, HTTPException):
        if request.path.startswith(('/pulse/data', '/pulse/snapshot', '/cartera/data')):
            return jsonify({'error': e.description or e.name}), e.code
        return e
    print(f'❌ error no previsto en {request.path}: {type(e).__name__}: {e}')
    traceback.print_exc()
    if request.path.startswith(('/pulse/data', '/pulse/snapshot', '/cartera/data', '/health/')):
        return jsonify({'error': 'No se pudieron calcular los datos. Prueba de nuevo en un minuto; '
                                 f'si sigue, avisa a soporte ({type(e).__name__}).'}), 500
    return 'Error interno', 500

@app.route('/health/carga')
def health_carga():
    """Cuantos hilos llega a tener el servidor. Es la prueba que falta.

    Hasta el 14/09 cada webhook lanzaba un hilo sin limite (ahora van a una
    cola, ver /webhook). La hipotesis de por que Kommo
    desactiva los webhooks es que en las rafagas —una operacion masiva en el CRM
    dispara cientos de POST juntos— se crean cientos de hilos, se agotan las
    conexiones a Supabase y las respuestas se vuelven lentas.

    Como leerlo:
      hilos_maximo cerca de 10-20  -> la hipotesis se cae, buscar en otro lado
      hilos_maximo en cientos      -> confirmada, corresponde poner una cola

    Los contadores se reinician con cada deploy o reinicio del servicio."""
    return jsonify({
        # Memoria del proceso (15/10: Render lo reinicio por pasarse del
        # limite). memoria_pico_mb es el maximo desde el arranque; si se acerca
        # al limite del plan, el proximo reinicio es cuestion de tiempo.
        **_memoria_mb(),
        'memoria_limite_plan_mb':     MEMORIA_LIMITE_MB,
        'memoria_freno_mb':           MEMORIA_FRENO_MB,
        'turnos_en_memoria':          {s: len(v[1]) for s, v in _turnos_cache.items()},
        'hilos_ahora':                threading.active_count(),
        'hilos_maximo':               _CARGA['hilos_maximo'],
        'cuando_el_maximo':           _CARGA['cuando_el_maximo'],
        'webhooks_desde_el_arranque': _CARGA['webhooks'],
        'arranque':                   _CARGA['arranque'],
        # Kommo desactiva el webhook con el mensaje "respuesta no valida", asi
        # que lo que importa no es solo el pico de hilos sino si alguna vez le
        # respondimos distinto de 200. Estos dos son las unicas formas conocidas
        # en que este endpoint puede fallar; si siguen en 0 despues de una
        # desactivacion, la causa esta fuera de la aplicacion.
        'hilos_rechazados':           _CARGA['hilos_rechazados'],
        'errores_body':               _CARGA['errores_body'],
        # La cola de /webhook. cola_ahora alta y creciendo = los trabajadores
        # no dan abasto; descartados_cola_llena arriba de 0 = eventos perdidos.
        'cola_ahora':                 _cola_webhooks.qsize(),
        'cola_maxima':                _CARGA['cola_maxima'],
        'cuando_cola_maxima':         _CARGA['cuando_cola_maxima'],
        'descartados_cola_llena':     _CARGA['descartados_cola_llena'],
        # La fila de mensajes y conversaciones (22/12): descartados aca SI son
        # mensajes perdidos. La de arriba es la de leads.
        'cola_prioritaria_ahora':     _cola_prioritaria.qsize(),
        'cola_prioritaria_maxima':    _CARGA['cola_prioritaria_maxima'],
        'cuando_cola_prioritaria_maxima': _CARGA['cuando_cola_prioritaria_maxima'],
        'descartados_prioritaria':    _CARGA['descartados_prioritaria'],
        'ignorados_duplicados':       _CARGA['ignorados_duplicados'],
        'procesados_cola':            _CARGA['procesados_cola'],
        'trabajadores_vivos':         sum(1 for t in _trabajadores if t.is_alive()),
        # Lo PRIMERO que hay que mirar. Recibir no es guardar: el 31/08 se
        # recibieron 65.000 webhooks y no se guardo ninguno, y este endpoint
        # decia que todo estaba bien porque solo miraba las lineas de arriba.
        # Sin fallos en los ultimos 15 minutos. Antes era "ningun fallo desde
        # el arranque", y un solo error dejaba la alarma encendida para siempre
        # aunque la base se hubiera recuperado.
        'guardando':                  _fallos_en(VENTANA_SALUD_SEG) == 0,
        'fallos_ultimos_15_min':      _fallos_en(VENTANA_SALUD_SEG),
        'cuando_ultima_escritura_ok': _CARGA['cuando_ultima_escritura_ok'],
        'reintentos_cola':            _CARGA['reintentos_cola'],
        'perdidos_tras_reintentos':   _CARGA['perdidos_tras_reintentos'],
        'escrituras_ok':              _CARGA['escrituras_ok'],
        'escrituras_fallidas':        _CARGA['escrituras_fallidas'],
        'ultimo_error_escritura':     _CARGA['ultimo_error_escritura'],
        'cuando_el_ultimo_error':     _CARGA['cuando_el_ultimo_error'],
        'eventos_no_guardados':       _CARGA['eventos_no_guardados'],
        'formas_desconocidas_vistas': len(_FORMAS_VISTAS),
        # Vaciado nocturno del JSON crudo de mas de CRUDO_DIAS dias (05/11).
        'vaciado_crudo':              _crudo_estado or None,
        # Reporte de cartera (Celltech): si el hilo vive y por donde va.
        'cartera':                    _estado_cartera(),
        'como_leerlo': 'guardando:false es la alarma que importa — llegan '
                       'webhooks y no se estan guardando; el motivo exacto '
                       'esta en ultimo_error_escritura. '
                       'hilos_maximo en cientos confirma que las rafagas '
                       'saturan el servidor; cerca de 10-20 lo descarta. '
                       'hilos_rechazados o errores_body arriba de 0 explican '
                       'las desactivaciones de Kommo.',
    })

# ========================
# VIGIA DEL WEBHOOK EN KOMMO
# ========================
# Kommo apaga el webhook en silencio: de nuestro lado nada falla, simplemente
# deja de llegar. Kommo avisa, pero a los administradores de la cuenta del
# CLIENTE, no a nosotros. Ventas Directas estuvo apagada del 09/09 al 14/09 y
# nos enteramos cinco dias despues mirando /health/actividad.
#
# Este vigia le pregunta a Kommo cada 5 minutos si nuestro webhook sigue activo
# en cada cuenta y manda un correo cuando no. SOLO avisa: reactivarlo cambia la
# configuracion del CRM del cliente, y eso lo decide una persona.
#
# El correo sale por un Google Apps Script (scripts/alerta_gmail.gs) y no por
# SMTP: Render bloquea los puertos SMTP en los servicios gratuitos desde
# septiembre de 2025, y asi tampoco se guarda en el servidor una contraseña con
# acceso al correo.
#
# Variables de entorno en Render:
#   KOMMO_TOKEN_<SUBDOMINIO>  token de larga duracion de cada cuenta
#   ALERTA_GMAIL_URL          URL del Apps Script publicado como aplicacion web
#   ALERTA_SECRETO            la misma clave que tiene el Apps Script
#   ALERTA_PARA               opcional; sin esto le llega al dueño del script

DESTINO_WEBHOOK = 'https://kommo-webhook-mp4u.onrender.com/webhook'
VIGIA_CADA_SEG = 300
# Mientras siga apagado se repite el aviso: un correo solo se pierde entre otros.
RECORDATORIO_SEG = 6 * 3600
# Un error de red suelto no es noticia: se avisa a la tercera revision seguida
# que no pudo hablar con Kommo (15 minutos). Un token rechazado se avisa ya.
FALLOS_RED_PARA_AVISAR = 3
PROBLEMAS_WEBHOOK = ('apagado', 'no_encontrado', 'token')

_vigia = {'hilo': None, 'pid': None, 'cuentas': {}, 'ultima_vuelta': None,
          'correos_enviados': 0, 'ultimo_error_correo': None}
_vigia_lock = threading.Lock()
_vigia_vuelta_lock = threading.Lock()

def _token_kommo(subdomain):
    return (os.environ.get(f'KOMMO_TOKEN_{subdomain.upper()}') or '').strip() or None

def _huella_token(subdomain):
    """Para comprobar que token quedo cargado en cada variable SIN mostrarlo
    (27/10): los primeros 8 caracteres de su SHA-256, su largo y la cuenta de
    Kommo a la que pertenece (viene adentro del token). Si una variable tiene
    el token de otra cuenta, se ve aca enseguida."""
    tok = _token_kommo(subdomain)
    if not tok:
        return None
    cuenta = None
    try:
        import base64
        carga = tok.split('.')[1]
        carga += '=' * (-len(carga) % 4)
        cuenta = json.loads(base64.urlsafe_b64decode(carga)).get('account_id')
    except Exception:
        pass
    return {'huella': hashlib.sha256(tok.encode()).hexdigest()[:8], 'largo': len(tok), 'cuenta_kommo': cuenta}

def _consultar_webhook_kommo(subdomain, token):
    """Estado de NUESTRO webhook en la cuenta: (estado, detalle, cambiado_ts).

    estado es 'activo', 'apagado', 'no_encontrado', 'token' (Kommo rechazo el
    token) o 'red' (no se pudo preguntar). cambiado_ts es el updated_at de
    Kommo: cuando lo apagan, es la hora exacta en que lo apago."""
    req = urllib.request.Request(
        f'https://{subdomain}.kommo.com/api/v4/webhooks',
        headers={'Authorization': f'Bearer {token}'})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            crudo = r.read().decode('utf-8')
        datos = json.loads(crudo) if crudo.strip() else {}
    except urllib.error.HTTPError as e:
        if e.code in (401, 403):
            return 'token', f'Kommo rechazo el token (HTTP {e.code})', None
        return 'red', f'Kommo respondio HTTP {e.code}', None
    except Exception as e:
        return 'red', f'{type(e).__name__}: {e}', None
    for w in (datos.get('_embedded') or {}).get('webhooks') or []:
        if (w.get('destination') or '').rstrip('/') == DESTINO_WEBHOOK:
            return ('apagado' if w.get('disabled') else 'activo'), None, w.get('updated_at')
    return 'no_encontrado', 'La cuenta no tiene un webhook apuntando a PULSE', None

def _aviso_para(previo, estado, ahora):
    """Decide si esta revision merece correo.

    No manda nada ni marca nada como avisado: eso lo hace quien llama, y SOLO si
    el correo salio. Asi un correo que falla se reintenta en la vuelta siguiente
    en vez de perderse.

    Devuelve (registro, aviso), con aviso 'nuevo', 'recordatorio', 'volvio',
    'red' o None."""
    reg = dict(previo or {})
    if estado == 'red':
        reg['fallos_red'] = reg.get('fallos_red', 0) + 1
        return reg, ('red' if reg['fallos_red'] == FALLOS_RED_PARA_AVISAR else None)
    reg['fallos_red'] = 0
    if estado != reg.get('estado'):
        reg['estado'], reg['desde'] = estado, ahora
    if estado in PROBLEMAS_WEBHOOK:
        if reg.get('avisado') != estado:
            return reg, 'nuevo'
        if ahora - (reg.get('ultimo_aviso') or 0) >= RECORDATORIO_SEG:
            return reg, 'recordatorio'
        return reg, None
    return reg, ('volvio' if reg.get('avisado') in PROBLEMAS_WEBHOOK else None)

def _hora_de_cuenta(ts, subdomain):
    try:
        tz = PULSE_CONFIG.get(subdomain, {}).get('tz_offset', -5)
        return f"{_ts_to_local(int(ts), tz).strftime('%d/%m/%Y %H:%M')} (UTC{tz:+d})"
    except (TypeError, ValueError):
        return 'hora desconocida'

def _texto_aviso(subdomain, aviso, reg, detalle, ahora):
    nombre = PULSE_CONFIG.get(subdomain, {}).get('nombre', subdomain)
    if aviso == 'volvio':
        return (f'PULSE: {nombre} vuelve a recibir datos',
                f'El webhook de {nombre} ({subdomain}) está activo otra vez.\n\n'
                'Lo que pasó mientras estuvo apagado no se recupera solo.')
    if aviso == 'red':
        return (f'PULSE: no se puede revisar {nombre}',
                f'Hace {FALLOS_RED_PARA_AVISAR} revisiones seguidas que no se puede '
                f'consultar a Kommo por {nombre} ({subdomain}).\n\n'
                f'Último error: {detalle}\n\n'
                'Puede ser algo pasajero de Kommo o de la red. Si sigue, revisar '
                '/health/vigia.')

    estado = reg.get('estado')
    if estado == 'token':
        asunto = f'PULSE: el token de Kommo de {nombre} ya no sirve'
        cuerpo = (f'Kommo rechaza el token de {nombre} ({subdomain}): {detalle}.\n\n'
                  'Mientras tanto no se puede saber si el webhook está activo. Hay '
                  'que crear un token nuevo en Kommo y cargarlo en Render como '
                  f'KOMMO_TOKEN_{subdomain.upper()}.')
    elif estado == 'no_encontrado':
        asunto = f'PULSE: {nombre} no tiene el webhook de PULSE'
        cuerpo = (f'En {nombre} ({subdomain}) no hay ningún webhook apuntando a '
                  f'{DESTINO_WEBHOOK}. Alguien lo borró o cambió la dirección, y sin '
                  'eso no llega ningún dato al dashboard.')
    else:
        asunto = f'PULSE: Kommo apagó el webhook de {nombre}'
        cuerpo = (f'Kommo apagó el webhook de {nombre} ({subdomain}) el '
                  f'{_hora_de_cuenta(reg.get("kommo_cambio_ts"), subdomain)}. Desde '
                  'entonces no llega ningún dato de esa cuenta al dashboard.\n\n'
                  'Kommo lo apaga cuando en 2 horas recibe más de 100 respuestas '
                  'lentas o con error. Hasta ahora la causa fueron operaciones '
                  'masivas en el CRM: mover, reasignar o importar cientos de leads '
                  'a la vez.\n\n'
                  'Para reactivarlo: en el Kommo de la cuenta, Ajustes -> '
                  f'Integraciones -> Webhooks -> el que apunta a {DESTINO_WEBHOOK} '
                  '-> Guardar.')
    if aviso == 'recordatorio':
        inicio = reg.get('kommo_cambio_ts') if estado == 'apagado' else reg.get('desde')
        try:
            horas = max(0, (ahora - int(inicio)) / 3600)
        except (TypeError, ValueError):
            horas = 0
        asunto = asunto.replace('PULSE:', f'PULSE (sigue, {horas:.0f} h):', 1)
        cuerpo = f'Lleva {horas:.0f} horas así.\n\n' + cuerpo
    return asunto, cuerpo

def _enviar_aviso(asunto, cuerpo):
    """Manda el correo por el Apps Script. True si el script confirmo con 'ok'.

    El error se guarda en _vigia para que /health/vigia diga por que no llego,
    en vez de que el aviso se pierda en los logs."""
    url = (os.environ.get('ALERTA_GMAIL_URL') or '').strip()
    secreto = (os.environ.get('ALERTA_SECRETO') or '').strip()
    if not url or not secreto:
        _vigia['ultimo_error_correo'] = 'Faltan ALERTA_GMAIL_URL o ALERTA_SECRETO en Render'
        return False
    datos = json.dumps({
        'secreto': secreto,
        'para':    (os.environ.get('ALERTA_PARA') or '').strip(),
        'asunto':  asunto,
        'cuerpo':  cuerpo,
    }).encode('utf-8')
    req = urllib.request.Request(url, data=datos, headers={'Content-Type': 'application/json'})
    try:
        # Google responde con una redireccion a la salida del script; urlopen
        # la sigue y ahi esta el 'ok'. El correo ya salio en el POST.
        with urllib.request.urlopen(req, timeout=30) as r:
            respuesta = r.read().decode('utf-8', 'replace').strip()
    except Exception as e:
        _vigia['ultimo_error_correo'] = f'{type(e).__name__}: {e}'
        print(f'❌ Vigia: no salio el correo: {e}')
        return False
    if respuesta != 'ok':
        _vigia['ultimo_error_correo'] = f'El Apps Script respondio: {respuesta[:200]}'
        print(f'❌ Vigia: el Apps Script no confirmo el envio')
        return False
    _vigia['correos_enviados'] += 1
    _vigia['ultimo_error_correo'] = None
    return True

def _vuelta_vigia(ahora=None):
    """Revisa todas las cuentas una vez y manda los avisos que correspondan."""
    with _vigia_vuelta_lock:
        ahora = ahora if ahora is not None else time.time()
        for subdomain in PULSE_CONFIG:
            token = _token_kommo(subdomain)
            if not token:
                _vigia['cuentas'][subdomain] = {'estado': 'sin_token', 'ultima_revision': ahora}
                continue
            previo = _vigia['cuentas'].get(subdomain)
            if (previo or {}).get('estado') == 'sin_token':
                previo = None
            estado, detalle, cambiado_ts = _consultar_webhook_kommo(subdomain, token)
            reg, aviso = _aviso_para(previo, estado, ahora)
            reg['ultima_revision'] = ahora
            reg['detalle'] = detalle
            if cambiado_ts:
                reg['kommo_cambio_ts'] = cambiado_ts
            if aviso:
                asunto, cuerpo = _texto_aviso(subdomain, aviso, reg, detalle, ahora)
                if _enviar_aviso(asunto, cuerpo):
                    if aviso in ('nuevo', 'recordatorio'):
                        reg['avisado'], reg['ultimo_aviso'] = reg['estado'], ahora
                    elif aviso == 'volvio':
                        reg['avisado'], reg['ultimo_aviso'] = None, ahora
            _vigia['cuentas'][subdomain] = reg
        try:
            _revisar_datos(ahora)
        except Exception as e:
            print(f'❌ Vigia (datos): {e}')
        _vigia['ultima_vuelta'] = ahora

# --- Lo que el webhook activo no dice (17/12) --------------------------------
# El 16/12 una operacion masiva de Ventas Directas lleno la cola, se perdieron
# 18.905 eventos y despues su webhook desaparecio, y nadie se entero en 17
# horas. Que el webhook figure activo no alcanza: tambien hay que avisar si
# se descartan eventos, si la base no guarda, o si una cuenta que suele
# recibir mensajes lleva demasiado tiempo de horario laboral sin ninguno.
#
# "Demasiado" sale del ritmo de la propia cuenta: se avisa cuando, a su ritmo
# de la ultima semana, ya tendrian que haber llegado SILENCIO_ESPERADOS
# mensajes y no llego ninguno. Con 15 esperados, que no llegue ninguno por
# casualidad tiene una probabilidad de 1 en 3 millones. Las cuentas con menos
# de RITMO_MINIMO mensajes por hora de atencion no se vigilan asi: callarse
# unas horas es normal para ellas.
SILENCIO_ESPERADOS = 15
# Y nunca antes de 90 minutos de horario: en Camara China (180 por hora) 15
# esperados son 5 minutos, y a primera hora el ritmo real es mucho menor que
# el promedio del dia. Una hora y media callada en horario ya no es normal.
SILENCIO_MINIMO_SEG = 90 * 60
RITMO_MINIMO = 1.0
RITMO_CADA_SEG = 3600

def _aviso_simple(clave, hay_problema, ahora, asunto, cuerpo, asunto_volvio, cuerpo_volvio):
    """Avisa al aparecer un problema, recuerda cada RECORDATORIO_SEG mientras
    siga, y avisa cuando se arregla. Marca 'avisado' solo si el correo salio."""
    reg = _vigia.setdefault('datos', {}).setdefault(clave, {})
    if hay_problema:
        if not reg.get('avisado'):
            if _enviar_aviso(asunto, cuerpo):
                reg.update(avisado=True, desde=ahora, ultimo_aviso=ahora)
        elif ahora - reg.get('ultimo_aviso', 0) >= RECORDATORIO_SEG:
            horas = (ahora - reg.get('desde', ahora)) / 3600
            if _enviar_aviso(asunto.replace('PULSE:', f'PULSE (sigue, {horas:.0f} h):', 1), cuerpo):
                reg['ultimo_aviso'] = ahora
    elif reg.get('avisado'):
        if _enviar_aviso(asunto_volvio, cuerpo_volvio):
            reg.update(avisado=False, ultimo_aviso=ahora)
    reg['problema'] = bool(hay_problema)

def _ritmo_de(cursor, subdomain, cfg, ahora):
    """Mensajes de clientes por hora de atencion, en la ultima semana."""
    cache = _vigia.setdefault('ritmo', {})
    v = cache.get(subdomain)
    if v and ahora - v[0] < RITMO_CADA_SEG:
        return v[1]
    tz, (h_ini, h_fin), dias = cfg['tz_offset'], cfg['horario'], _dias_lab(cfg)
    desde = int(ahora) - 7 * 86400
    cursor.execute('SELECT ts FROM mensajes_cliente WHERE subdomain = %s AND ts > %s', (subdomain, desde))
    n = sum(1 for (ts,) in cursor.fetchall() if _en_horario_laboral(_ts_to_local(ts, tz), h_ini, h_fin, dias))
    horas = _work_seconds_between(_ts_to_local(desde, tz), _ts_to_local(int(ahora), tz), h_ini, h_fin, dias) / 3600
    ritmo = n / horas if horas else 0
    cache[subdomain] = (ahora, ritmo)
    return ritmo

def _revisar_datos(ahora):
    # 1. Eventos descartados por una fila llena desde la vuelta anterior. Los
    # de la fila de mensajes son mensajes perdidos; los de la de leads, solo
    # cambios de leads (22/12).
    for clave, que, recuperar in (
            ('descartados_prioritaria', 'MENSAJES de chat',
             'Esos mensajes faltan en el tablero: cuando pase, recuperarlos con '
             'scripts/rellenar_huecos.py para esa ventana.'),
            ('descartados_cola_llena', 'cambios de leads',
             'Los mensajes de chat NO se pierden (van por otra fila). Esos leads '
             'pueden quedar con el responsable o la etapa de antes hasta su '
             'proximo cambio en Kommo.')):
        total = _CARGA[clave]
        nuevos = total - _vigia.get('visto_' + clave, total)
        _vigia['visto_' + clave] = total
        if nuevos > 0:
            _enviar_aviso(f'PULSE: se descartaron {nuevos:,} avisos de Kommo ({que})'.replace(',', '.'),
                          f'En los últimos {VIGIA_CADA_SEG // 60} minutos la fila de {que} se llenó y '
                          f'se perdieron {nuevos:,} avisos.\n\n'.replace(',', '.') +
                          'Suele ser una operación masiva en el Kommo de un cliente (mover, reasignar o '
                          'importar muchos leads). Revisar /health/carga.\n\n' + recuperar)
    # 2. La base no esta guardando.
    fallos = _fallos_en(VENTANA_SALUD_SEG)
    _aviso_simple('__base__', fallos > 0, ahora,
                  'PULSE: los webhooks no se están guardando',
                  f'En los últimos 15 minutos fallaron {fallos} escrituras en la base. '
                  f'Último error: {_CARGA.get("ultimo_error_escritura")}\n\nRevisar /health/carga y Supabase.',
                  'PULSE: la base vuelve a guardar', 'Las escrituras en la base volvieron a funcionar.')
    # 3. Cuentas en silencio durante su horario de atencion.
    conn = get_conn()
    try:
        c = conn.cursor()
        for sub, cfg in PULSE_CONFIG.items():
            ritmo = _ritmo_de(c, sub, cfg, ahora)
            c.execute('SELECT MAX(ts) FROM mensajes_cliente WHERE subdomain = %s', (sub,))
            ultimo = (c.fetchone() or [None])[0]
            if not ultimo or ritmo < RITMO_MINIMO:
                _vigia['datos'].setdefault(sub, {})['problema'] = False
                continue
            h_ini, h_fin = cfg['horario']
            callado = _calc_tiempo_efectivo(int(ultimo), int(ahora), cfg['tz_offset'], h_ini, h_fin, _dias_lab(cfg))
            esperados = ritmo * callado / 3600
            nombre = cfg.get('nombre', sub)
            _aviso_simple(sub, esperados >= SILENCIO_ESPERADOS and callado >= SILENCIO_MINIMO_SEG, ahora,
                          f'PULSE: {nombre} no recibe mensajes',
                          f'{nombre} ({sub}) lleva {callado / 3600:.1f} horas de su horario de atención sin '
                          f'ningún mensaje de clientes. A su ritmo de la última semana ({ritmo:.0f} por hora) '
                          f'ya tendrían que haber llegado unos {esperados:.0f}.\n\n'
                          f'Último mensaje: {_hora_de_cuenta(ultimo, sub)}.\n\n'
                          'Revisar en el Kommo de la cuenta que el webhook de PULSE exista y esté activo, '
                          'y /health/vigia.',
                          f'PULSE: {nombre} vuelve a recibir mensajes',
                          f'Volvieron a llegar mensajes de {nombre} ({sub}). Lo del medio se recupera '
                          'con scripts/rellenar_huecos.py.')
    finally:
        conn.close()

# --- Leads eliminados y fusionados en Kommo (27/10) --------------------------
# Kommo registra cada lead eliminado (evento lead_deleted) y cada fusion
# (entity_merged en el lead que queda). Una fusion es un eliminado y una fusion
# del mismo usuario con 5 segundos o menos de diferencia: medido en Camara
# China, 34 de 34 se emparejan sin dudas. Las 46 "fusiones" sin eliminado al
# lado son de contactos y no tocan ningun lead. Si una fusion no se puede
# emparejar con certeza, el lead se trata como eliminado, que es lo seguro.
ELIMINADOS_DESDE_DIAS = 120     # cuanto hacia atras se revisa la primera vez
ELIMINADOS_VENTANA_SEG = 7 * 86400
ELIMINADOS_SEG_POR_VUELTA = 45  # tope de tiempo por cuenta y por vuelta
FUSION_MAX_SEG = 5
TURNO_ELIMINADOS_SEG = 600     # vencimiento del turno de una cuenta

def _kommo_get(subdomain, token, ruta):
    """GET de solo lectura a la API de Kommo. None si no hay contenido (204)."""
    req = urllib.request.Request(f'https://{subdomain}.kommo.com{ruta}',
                                 headers={'Authorization': f'Bearer {token}'})
    with urllib.request.urlopen(req, timeout=30) as r:
        cuerpo = r.read()
        return json.loads(cuerpo) if cuerpo else None

def _eventos_kommo(subdomain, token, tipo, desde, hasta):
    """Todos los eventos de un tipo entre dos fechas (paginando)."""
    fuera, pagina = [], 1
    while pagina <= 100:
        d = _kommo_get(subdomain, token, f'/api/v4/events?filter[type]={tipo}'
                       f'&filter[created_at][from]={int(desde)}&filter[created_at][to]={int(hasta)}'
                       f'&limit=100&page={pagina}')
        evs = ((d or {}).get('_embedded') or {}).get('events') or []
        if not evs:
            break
        fuera += [e for e in evs if e.get('entity_type') == 'lead']
        pagina += 1
    return fuera

def _emparejar_fusiones(eliminados, fusiones):
    """{lead eliminado: lead que quedo} para los eliminados que fueron una
    fusion. Solo cuando hay exactamente una fusion candidata."""
    pares = {}
    for e in eliminados:
        cand = {str(f['entity_id']) for f in fusiones
                if f.get('created_by') == e.get('created_by')
                and abs(int(f['created_at']) - int(e['created_at'])) <= FUSION_MAX_SEG
                and str(f['entity_id']) != str(e['entity_id'])}
        if len(cand) == 1:
            pares[str(e['entity_id'])] = cand.pop()
    return pares

def _destino_final(conn, subdomain, lead_id):
    """El lead donde terminaron los mensajes, siguiendo cadenas (A en B, B en C)."""
    c = conn.cursor()
    vistos = set()
    while lead_id and lead_id not in vistos:
        vistos.add(lead_id)
        c.execute('SELECT fusionado_en FROM leads_eliminados WHERE subdomain = %s AND lead_id = %s',
                  (subdomain, lead_id))
        fila = c.fetchone()
        if not fila or not fila[0]:
            return lead_id
        lead_id = fila[0]
    return lead_id

def _aplicar_fusion(conn, subdomain, viejo, nuevo):
    """Pasa los mensajes del lead absorbido al que quedo, como hace Kommo, y
    borra su fila de estado (el que quedo tiene la suya). Los tiempos ya medidos
    no cambian: son los mismos mensajes con otro numero de lead."""
    c = conn.cursor()
    # mensajes_cliente: la clave incluye el ts; si el que quedo ya tiene un
    # mensaje en el mismo segundo, el del viejo sobra.
    c.execute('''UPDATE mensajes_cliente m SET lead_id = %s
                  WHERE m.subdomain = %s AND m.lead_id = %s
                    AND NOT EXISTS (SELECT 1 FROM mensajes_cliente o
                                     WHERE o.subdomain = m.subdomain AND o.lead_id = %s AND o.ts = m.ts)''',
              (nuevo, subdomain, viejo, nuevo))
    movidos_cli = c.rowcount
    c.execute('DELETE FROM mensajes_cliente WHERE subdomain = %s AND lead_id = %s', (subdomain, viejo))
    c.execute('UPDATE mensajes_asesor SET lead_id = %s WHERE subdomain = %s AND lead_id = %s',
              (nuevo, subdomain, viejo))
    movidos_asr = c.rowcount
    c.execute('DELETE FROM leads_estado WHERE subdomain = %s AND lead_id = %s', (subdomain, viejo))
    return movidos_cli, movidos_asr

def _sincronizar_eliminados(subdomain, token, ahora=None):
    """Revisa los eventos de Kommo desde la ultima vez y aplica lo nuevo.
    Avanza por ventanas de una semana; la primera vez arranca
    ELIMINADOS_DESDE_DIAS atras y se pone al dia en pocas vueltas."""
    ahora = int(ahora if ahora is not None else time.time())
    limite = ahora - 60          # lo ultimo se deja para la proxima: la fusion puede no estar completa
    inicio_vuelta = time.monotonic()
    resumen = {'eliminados': 0, 'fusionados': 0, 'restaurados': 0, 'mensajes_movidos': 0}
    conn = get_conn()
    mi_turno = None
    try:
        c = conn.cursor()
        # Turno por cuenta: en un deploy conviven dos copias del servidor y las
        # dos limpiaban lo mismo; una esperaba a la otra hasta el timeout de la
        # base (Ventas Directas, 27/10). El turno es una fila con vencimiento y
        # no un candado de Postgres: con el pooler de Supabase un candado de
        # sesion queda en otra conexion y no se suelta (Ventas Directas quedo
        # trabada asi). Si el servidor muere a mitad, el turno vence solo.
        mi_turno = int(time.time()) + TURNO_ELIMINADOS_SEG
        c.execute('''INSERT INTO kommo_sync (subdomain, clave, valor) VALUES (%s, 'eliminados_turno', %s)
                     ON CONFLICT (subdomain, clave) DO UPDATE SET valor = EXCLUDED.valor
                     WHERE kommo_sync.valor < %s RETURNING valor''', (subdomain, mi_turno, int(time.time())))
        tengo = c.fetchone() is not None
        conn.commit()
        if not tengo:
            mi_turno = None
            return {'omitido': 'otra copia del servidor esta revisando esta cuenta'}
        c.execute("SELECT valor FROM kommo_sync WHERE subdomain = %s AND clave = 'eliminados_hasta'", (subdomain,))
        fila = c.fetchone()
        # Se cierra la transaccion ANTES de ir a Kommo (05/11): quedaba abierta
        # minutos mientras se esperaba la API ("idle in transaction" en
        # Supabase) y eso no deja a Postgres limpiar filas viejas en ninguna
        # tabla, que despues se leen de mas del disco.
        conn.commit()
        desde = fila[0] if fila else ahora - ELIMINADOS_DESDE_DIAS * 86400
        while desde < limite and time.monotonic() - inicio_vuelta < ELIMINADOS_SEG_POR_VUELTA:
            hasta = min(desde + ELIMINADOS_VENTANA_SEG, limite)
            eliminados = _eventos_kommo(subdomain, token, 'lead_deleted', desde, hasta)
            # Las fusiones con margen: el par puede caer a los dos lados del borde.
            fusiones = _eventos_kommo(subdomain, token, 'entity_merged', desde - FUSION_MAX_SEG, hasta + FUSION_MAX_SEG) if eliminados else []
            restaurados = _eventos_kommo(subdomain, token, 'lead_restored', desde, hasta)
            pares = _emparejar_fusiones(eliminados, fusiones)
            # Una eliminacion seguida de una restauracion en la misma ventana se
            # salta: asi revisar dos veces la misma ventana no hace nada nuevo.
            restaurado_ts = {}
            for e in restaurados:
                restaurado_ts[str(e['entity_id'])] = max(restaurado_ts.get(str(e['entity_id']), 0), int(e['created_at']))
            cambio = False
            # Todos los eliminados de la ventana en UNA sentencia; antes era una
            # ida y vuelta a la base por lead, y en Ecoambiental son miles.
            filas, vistos_ids = [], set()
            for e in sorted(eliminados, key=lambda e: int(e['created_at'])):
                lid = str(e['entity_id'])
                if restaurado_ts.get(lid, 0) > int(e['created_at']) or lid in vistos_ids:
                    continue
                vistos_ids.add(lid)
                filas.append((subdomain, lid, int(e['created_at']), pares.get(lid)))
            if filas:
                nuevos = execute_values(c, '''INSERT INTO leads_eliminados (subdomain, lead_id, eliminado_ts, fusionado_en)
                                              VALUES %s ON CONFLICT (subdomain, lead_id) DO NOTHING RETURNING lead_id''',
                                        filas, fetch=True)
                if nuevos:
                    resumen['eliminados'] += len(nuevos)
                    cambio = True
            # Las fusiones, una sola vez cada una y en orden: las cadenas
            # (A en B, B en C) dependen de que A se aplique antes que B.
            pendientes = set()
            if pares:
                c.execute('SELECT lead_id FROM leads_eliminados WHERE subdomain = %s AND lead_id = ANY(%s) AND aplicado_ts IS NULL',
                          (subdomain, list(pares)))
                pendientes = {r[0] for r in c.fetchall()}
            for e in sorted(eliminados, key=lambda e: int(e['created_at'])):
                lid = str(e['entity_id'])
                if lid in pendientes:
                    pendientes.discard(lid)
                    destino = _destino_final(conn, subdomain, pares[lid])
                    m_cli, m_asr = _aplicar_fusion(conn, subdomain, lid, destino)
                    c.execute('UPDATE leads_eliminados SET aplicado_ts = %s WHERE subdomain = %s AND lead_id = %s',
                              (ahora, subdomain, lid))
                    resumen['fusionados'] += 1
                    resumen['mensajes_movidos'] += m_cli + m_asr
                    cambio = True
            for e in restaurados:
                # Un lead restaurado vuelve a las listas. Si habia sido una
                # fusion, sus mensajes ya estan en el otro lead y ahi se quedan.
                c.execute('DELETE FROM leads_eliminados WHERE subdomain = %s AND lead_id = %s AND fusionado_en IS NULL',
                          (subdomain, str(e['entity_id'])))
                if c.rowcount:
                    resumen['restaurados'] += 1
                    cambio = True
            # (restaurados son pocos: uno por uno esta bien)
            c.execute('''INSERT INTO kommo_sync (subdomain, clave, valor) VALUES (%s, 'eliminados_hasta', %s)
                         ON CONFLICT (subdomain, clave) DO UPDATE SET valor = EXCLUDED.valor''', (subdomain, hasta))
            # El turno se renueva con cada ventana terminada.
            nuevo_turno = int(time.time()) + TURNO_ELIMINADOS_SEG
            c.execute('''UPDATE kommo_sync SET valor = %s
                          WHERE subdomain = %s AND clave = 'eliminados_turno' AND valor = %s''',
                      (nuevo_turno, subdomain, mi_turno))
            mi_turno = nuevo_turno
            conn.commit()
            if cambio:
                # Los turnos y las listas guardados ya no reflejan los mensajes.
                _turnos_cache.pop(subdomain, None)
                for cache in (_ahora_cache, _cmp_cache, _periodo_cache):
                    cache.clear()
            desde = hasta
        resumen['revisado_hasta'] = desde
        return resumen
    except Exception:
        conn.rollback()
        raise
    finally:
        # Se suelta el turno, si todavia es mio.
        try:
            conn.rollback()
            if mi_turno:
                conn.cursor().execute('''UPDATE kommo_sync SET valor = 0
                                          WHERE subdomain = %s AND clave = 'eliminados_turno' AND valor = %s''',
                                      (subdomain, mi_turno))
                conn.commit()
        except Exception:
            pass
        conn.close()

# La limpieza corre en su propio hilo (27/10): la primera vez revisa 120 dias
# y en las cuentas grandes tarda; dentro de la vuelta del vigia atrasaba la
# alerta de webhook apagado, que es lo urgente.
_eliminados_estado = {}
_eliminados_hilo = {'hilo': None, 'pid': None}

# --- JSON crudo viejo de 'eventos' (05/11) -----------------------------------
# Supabase aviso que la base gastaba su presupuesto de disco. 'eventos' pesaba
# 4,1 GB en una base de 1 GB de RAM, y ~3 GB eran el JSON crudo de cada
# webhook: lo que el tablero usa ya se copio a las otras tablas al llegar. El
# JSON solo se relee en los backfills y en los diagnosticos (/health/campos,
# /health/conversacion), que miran lo reciente. Se guarda CRUDO_DIAS (Juan
# eligio 15) y despues se vacia; la fila queda, sin el JSON, porque la cobertura
# y la fecha minima del tablero cuentan filas por dia. Lo viejo, si hace falta,
# sale del registro de eventos de Kommo (scripts/rellenar_huecos.py).
#
# Corre de madrugada, en lotes chicos con pausa, para no gastar el disco de
# golpe: la primera vez son ~2,4 millones de filas y lleva unas tres noches.
# Avanza por id con un puntero en kommo_sync, asi no vuelve a recorrer lo ya
# vaciado.
CRUDO_DIAS = 15
CRUDO_LOTE = 2000
CRUDO_MAX_POR_VUELTA = 15000          # por vuelta del hilo, cada 5 minutos
CRUDO_HORAS_UTC = range(6, 12)        # 1 a 7 de la mañana en Ecuador, Peru y Panama
_crudo_estado = {}

def _vaciar_crudo_viejo(forzar=False):
    ahora = datetime.now()             # el mismo reloj con que se escribe capturado_at
    if not forzar and datetime.utcnow().hour not in CRUDO_HORAS_UTC:
        return None
    corte = (ahora - timedelta(days=CRUDO_DIAS)).isoformat()
    vaciadas = 0
    conn = get_conn()
    try:
        c = conn.cursor()
        c.execute("SELECT valor FROM kommo_sync WHERE subdomain = '*' AND clave = 'crudo_vaciado_id'")
        fila = c.fetchone()
        desde = fila[0] if fila else 0
        conn.commit()
        while vaciadas < CRUDO_MAX_POR_VUELTA:
            hasta = desde + CRUDO_LOTE
            # El ultimo evento del bloque: si ya es mas nuevo que el corte, este
            # bloque es el borde y el puntero no pasa de aca.
            c.execute('SELECT capturado_at FROM eventos WHERE id <= %s AND capturado_at IS NOT NULL '
                      'ORDER BY id DESC LIMIT 1', (hasta,))
            ult = c.fetchone()
            c.execute('UPDATE eventos SET raw_data = NULL WHERE id > %s AND id <= %s '
                      'AND capturado_at < %s AND raw_data IS NOT NULL', (desde, hasta, corte))
            vaciadas += c.rowcount
            borde = not ult or ult[0] >= corte
            if not borde:
                # GREATEST: en un deploy pueden correr dos copias a la vez.
                c.execute('''INSERT INTO kommo_sync (subdomain, clave, valor) VALUES ('*', 'crudo_vaciado_id', %s)
                             ON CONFLICT (subdomain, clave) DO UPDATE
                             SET valor = GREATEST(kommo_sync.valor, EXCLUDED.valor)''', (hasta,))
            conn.commit()
            if borde:
                break
            desde = hasta
            time.sleep(0.5)
        return {'vaciadas': vaciadas, 'puntero_id': desde, 'corte': corte, 'al_dia': borde}
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()

def _bucle_eliminados():
    time.sleep(120)
    while True:
        for subdomain in PULSE_CONFIG:
            token = _token_kommo(subdomain)
            if not token:
                continue
            try:
                r = _sincronizar_eliminados(subdomain, token)
                r['cuando'] = int(time.time())
                _eliminados_estado[subdomain] = r
            except Exception as e:
                _eliminados_estado[subdomain] = {'error': f'{type(e).__name__}: {e}'[:200], 'cuando': int(time.time())}
                print(f'⚠️ eliminados {subdomain}: {e}')
        try:
            r = _vaciar_crudo_viejo()
            if r is not None:
                r['cuando'] = int(time.time())
                _crudo_estado.update(r)
                _crudo_estado['total_vaciadas_desde_arranque'] = _crudo_estado.get('total_vaciadas_desde_arranque', 0) + r['vaciadas']
        except Exception as e:
            _crudo_estado.update({'error': f'{type(e).__name__}: {e}'[:200], 'cuando': int(time.time())})
            print(f'⚠️ vaciado de crudo: {e}')
        time.sleep(VIGIA_CADA_SEG)

def _bucle_vigia():
    # Espera antes de la primera vuelta: en un deploy el proceso viejo y el
    # nuevo conviven un rato y los dos mandarian el mismo aviso.
    time.sleep(90)
    while True:
        try:
            _vuelta_vigia()
        except Exception as e:
            print(f'❌ Vigia: {e}')
        time.sleep(VIGIA_CADA_SEG)

def _asegurar_vigia():
    """Arranca el vigia dentro del proceso que atiende. Misma razon que
    _asegurar_trabajadores para no arrancarlo al importar."""
    def vivo():
        return (_vigia['pid'] == os.getpid() and _vigia['hilo'] is not None
                and _vigia['hilo'].is_alive())
    if vivo():
        return
    with _vigia_lock:
        if vivo():
            return
        hilo = threading.Thread(target=_bucle_vigia, daemon=True, name='vigia-kommo')
        hilo.start()
        _vigia['hilo'], _vigia['pid'] = hilo, os.getpid()
        if not (_eliminados_hilo['pid'] == os.getpid() and _eliminados_hilo['hilo'] is not None
                and _eliminados_hilo['hilo'].is_alive()):
            h2 = threading.Thread(target=_bucle_eliminados, daemon=True, name='eliminados-kommo')
            h2.start()
            _eliminados_hilo['hilo'], _eliminados_hilo['pid'] = h2, os.getpid()

def _fecha_iso(ts):
    try:
        return datetime.utcfromtimestamp(int(ts)).isoformat() + 'Z' if ts else None
    except (TypeError, ValueError):
        return None

@app.route('/health/vigia')
def health_vigia():
    """Lo que vio el vigia en su ultima vuelta. No muestra tokens ni la URL ni
    la clave del correo: solo si estan cargados."""
    _asegurar_vigia()
    cuentas = {
        sub: {
            'estado':              reg.get('estado'),
            'desde':               _fecha_iso(reg.get('desde')),
            'kommo_ultimo_cambio': _fecha_iso(reg.get('kommo_cambio_ts')),
            'ultima_revision':     _fecha_iso(reg.get('ultima_revision')),
            'avisado':             reg.get('avisado'),
            'detalle':             reg.get('detalle'),
            'token':               _huella_token(sub),
            'eliminados':          _eliminados_estado.get(sub),
        }
        for sub, reg in _vigia['cuentas'].items()
    }
    return jsonify({
        'vigia_vivo':          bool(_vigia['hilo'] is not None and _vigia['hilo'].is_alive()),
        'revisa_cada_min':     VIGIA_CADA_SEG // 60,
        'ultima_vuelta':       _fecha_iso(_vigia['ultima_vuelta']),
        'correo_configurado':  bool((os.environ.get('ALERTA_GMAIL_URL') or '').strip()
                                    and (os.environ.get('ALERTA_SECRETO') or '').strip()),
        'cuentas_sin_token':   [s for s in PULSE_CONFIG if not _token_kommo(s)],
        'correos_enviados':    _vigia['correos_enviados'],
        'ultimo_error_correo': _vigia['ultimo_error_correo'],
        'cuentas':             cuentas,
    })

@app.route('/health/vigia/prueba')
@token_requerido
def health_vigia_prueba():
    """Revisa las cuentas AHORA y manda un correo de prueba con el resultado.
    Sirve para confirmar la configuracion sin esperar a que Kommo apague algo."""
    _asegurar_vigia()
    _vuelta_vigia()
    lineas = []
    for sub in PULSE_CONFIG:
        reg = _vigia['cuentas'].get(sub, {})
        extra = f" ({reg['detalle']})" if reg.get('detalle') else ''
        lineas.append(f"- {PULSE_CONFIG[sub].get('nombre', sub)}: {reg.get('estado')}{extra}")
    enviado = _enviar_aviso(
        'PULSE: prueba de alertas',
        'Si llegó este correo, las alertas de PULSE funcionan.\n\n'
        'Estado del webhook en cada cuenta:\n' + '\n'.join(lineas))
    return jsonify({
        'correo_enviado': enviado,
        'error_correo':   _vigia['ultimo_error_correo'],
        'cuentas':        {s: _vigia['cuentas'].get(s, {}).get('estado') for s in PULSE_CONFIG},
    })

@app.route('/ping')
def ping():
    """Responde sin tocar la base: sirve para saber si el servidor esta vivo
    aunque la base este lenta o caida.

    Util para un monitor externo (UptimeRobot y similares) que avise cuando el
    servicio deja de responder, que es cuando Kommo empieza a contar fallos y
    termina desactivando el webhook."""
    return jsonify({'ok': True, 'ts': datetime.utcnow().isoformat()})

# Margen desde la apertura antes de que el dia de hoy cuente como hueco: a
# primera hora todavia no tiene por que haber llegado nada.
GRACIA_APERTURA_HORAS = 3

# Sin recibir nada por mas de esto, se da la cuenta por caida. Cubre una noche
# entera y un fin de semana corto sin dar falsas alarmas.
HORAS_PARA_DARLO_POR_CAIDO = 20

@app.route('/health/actividad')
def health_actividad():
    """Detecta huecos en la captura: dias sin un solo evento recibido.

    Si el webhook de Kommo se desactiva dejamos de recibir mensajes en
    silencio. Nada falla, no hay error en los logs: simplemente no llega nada,
    y el dashboard sigue mostrando numeros como si todo estuviera bien. Peor:
    los leads de esos dias quedan sin sus mensajes, asi que la espera real no
    se puede reconstruir y el contador de 'sin responder' los ignora.

    Un dia laborable con cero eventos es la senal de que el webhook se cayo."""
    try:
        dias = min(int(request.args.get('dias', 45)), 180)
    except ValueError:
        dias = 45
    desde = (datetime.utcnow() - timedelta(days=dias)).strftime('%Y-%m-%d')
    hoy = datetime.utcnow().date()

    # Todo por cuenta y por indice (12/11). Antes eran dos consultas sobre
    # 'eventos' entera —4 GB— que tardaban mas de 90 s y gastaban el disco de
    # Supabase. Los dias con datos se preguntan dia por dia con EXISTS, como en
    # _cobertura; solo los ultimos 7 dias se cuentan fila por fila.
    hace_7 = (hoy - timedelta(days=7)).strftime('%Y-%m-%d')
    ahora_ts = int(time.time())
    por_sub, ultimos, mensajes = defaultdict(dict), {}, {}
    conn = get_conn()
    try:
        c = conn.cursor()
        for sub in PULSE_CONFIG:
            c.execute('SELECT MAX(capturado_at) FROM eventos WHERE subdomain = %s', (sub,))
            ultimos[sub] = (c.fetchone() or [None])[0]
            c.execute(
                '''SELECT to_char(d, 'YYYY-MM-DD')
                     FROM generate_series(%s::date, %s::date, interval '1 day') AS d
                    WHERE EXISTS (SELECT 1 FROM eventos e
                                   WHERE e.subdomain = %s
                                     AND e.capturado_at >= to_char(d, 'YYYY-MM-DD')
                                     AND e.capturado_at <  to_char(d + interval '1 day', 'YYYY-MM-DD'))''',
                (desde, hoy.strftime('%Y-%m-%d'), sub))
            for (dia,) in c.fetchall():
                por_sub[sub][dia] = 1
            c.execute('''SELECT LEFT(capturado_at, 10), COUNT(*) FROM eventos
                          WHERE subdomain = %s AND capturado_at >= %s GROUP BY 1''', (sub, hace_7))
            for dia, n in c.fetchall():
                por_sub[sub][dia] = n
            # Entrada y salida por separado (12/11): que llegue algo no dice
            # que lleguen las dos. Sin salientes no hay tiempos que medir.
            fila = {}
            for tabla, clave in (('mensajes_cliente', 'entrada'), ('mensajes_asesor', 'salida')):
                # Separadas: juntas, el MAX ya no sale del indice y recorre
                # todos los mensajes de la cuenta.
                c.execute(f'SELECT MAX(ts) FROM {tabla} WHERE subdomain = %s', (sub,))
                ultimo_ts = (c.fetchone() or [None])[0]
                c.execute(f'SELECT COUNT(*) FROM {tabla} WHERE subdomain = %s AND ts > %s',
                          (sub, ahora_ts - 86400))
                fila[clave] = (ultimo_ts, (c.fetchone() or [0])[0])
            mensajes[sub] = fila
    finally:
        conn.close()

    resultado = {}
    for subdomain in PULSE_CONFIG:
        conteo = por_sub.get(subdomain, {})
        if not conteo:
            resultado[subdomain] = {'sin_datos': True}
            continue
        primero  = datetime.strptime(min(conteo), '%Y-%m-%d').date()
        cfg_sub  = PULSE_CONFIG[subdomain]
        dias_lab = cfg_sub['dias_laborables']
        # Hora local del cliente, para saber si el dia de hoy ya arranco.
        hora_local = (datetime.utcnow() + timedelta(hours=cfg_sub['tz_offset'])).hour
        apertura   = cfg_sub['horario'][0]

        huecos = []
        d = primero
        # <= hoy, no < hoy: antes el bucle cortaba ayer y una caida que empezaba
        # un viernes y seguia el lunes daba CERO huecos, porque el unico dia
        # laborable vacio era justamente hoy. Paso en gruporegalado: 78 horas sin
        # recibir nada y el endpoint respondia ok:true.
        while d <= hoy:
            # Solo alarman los dias laborables: un domingo sin eventos es normal.
            if d.weekday() in dias_lab and conteo.get(d.strftime('%Y-%m-%d'), 0) == 0:
                # Hoy recien cuenta pasado un margen desde la apertura: a primera
                # hora todavia no tiene por que haber llegado nada.
                if d < hoy or hora_local >= apertura + GRACIA_APERTURA_HORAS:
                    huecos.append(d.strftime('%Y-%m-%d'))
            d += timedelta(days=1)

        ultimo = ultimos.get(subdomain)
        horas_sin_recibir = None
        if ultimo:
            try:
                horas_sin_recibir = round(
                    (datetime.utcnow() - datetime.fromisoformat(ultimo)).total_seconds() / 3600, 1)
            except ValueError:
                pass

        # 'recibiendo' mira el AHORA; los huecos son historia. Antes se mezclaban
        # en un solo 'ok' y una cuenta que se cayo hace cinco dias y ya se
        # reconecto seguia figurando en false, con horas_sin_recibir en 0.0 al
        # lado. Eso llevo a reconectar un webhook que estaba funcionando bien.
        recibiendo = (
            horas_sin_recibir is not None
            and horas_sin_recibir <= HORAS_PARA_DARLO_POR_CAIDO
        )
        resultado[subdomain] = {
            'recibiendo':         recibiendo,
            'ultimo_evento':      ultimo,
            'horas_sin_recibir':  horas_sin_recibir,
            'huecos_historicos':  len(huecos),
            'dias_laborables_sin_un_solo_evento': huecos,
            'dias_con_datos':     len(conteo),
            'eventos_ultimos_7d': sum(
                n for dia, n in conteo.items()
                if dia >= (hoy - timedelta(days=7)).strftime('%Y-%m-%d')
            ),
        }
        for clave, (ultimo_ts, n) in mensajes.get(subdomain, {}).items():
            horas = round((ahora_ts - ultimo_ts) / 3600, 1) if ultimo_ts else None
            resultado[subdomain].update({
                f'{clave}_llegando':     horas is not None and horas <= HORAS_PARA_DARLO_POR_CAIDO,
                f'ultima_{clave}':       _ts_to_local(ultimo_ts, cfg_sub['tz_offset']).strftime('%d/%m %H:%M') if ultimo_ts else None,
                f'horas_sin_{clave}':    horas,
                f'{clave}_ultimas_24h':  n,
            })

    caidas = [s for s, r in resultado.items() if not r.get('recibiendo')]
    sin_mensajes = [s for s, r in resultado.items()
                    if not r.get('sin_datos') and not (r.get('entrada_llegando') and r.get('salida_llegando'))]
    return jsonify({
        # Lo unico que hay que mirar para saber si algo esta roto AHORA.
        'todo_recibiendo': not caidas,
        'caidas_ahora':    caidas,
        # Cuentas a las que no les llego entrada o salida en las ultimas 20 h.
        # De noche o en fin de semana puede ser normal; de dia, no.
        'entrada_y_salida_ok':      not sin_mensajes,
        'sin_entrada_o_salida':     sin_mensajes,
        'ventana_dias':    dias,
        'subdominios':     resultado,
    })

@app.route('/health/alta')
@token_requerido
def health_alta():
    """Herramienta para dar de alta una cuenta nueva.

    Sin ?subdomain: lista TODOS los subdominios que estan mandando eventos,
    incluidos los que todavia no estan en PULSE_CONFIG. Sirve para confirmar
    que el webhook de una cuenta nueva ya esta conectado.

    Con ?subdomain=X: lista los nombres de campos custom que realmente llegan,
    con un valor de ejemplo. Cada cuenta de Kommo nombra distinto sus campos de
    fecha de ultimo mensaje ('F Ult msj cliente', 'F ult msj cliente seg',
    'F utl msj cliente'...), asi que hay que leerlos en vez de adivinarlos: un
    nombre mal configurado no da error, simplemente no mide nada.

    Los campos cuyo valor parece un epoch de 10 digitos son los candidatos."""
    subdomain = request.args.get('subdomain', '').strip()
    conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)

        if not subdomain:
            c.execute('''SELECT subdomain,
                                COUNT(*)              AS eventos,
                                MAX(capturado_at)     AS ultimo
                         FROM eventos GROUP BY 1 ORDER BY 2 DESC''')
            filas = [dict(r) for r in c.fetchall()]
            for f in filas:
                f['configurado_en_pulse'] = f['subdomain'] in PULSE_CONFIG
            return jsonify({
                'subdominios': filas,
                'como_seguir': 'Volve a llamar con ?subdomain=<nombre> para ver sus campos custom.',
            })

        c.execute(
            "SELECT raw_data FROM eventos "
            "WHERE subdomain = %s AND tipo_evento = 'lead_update' "
            "ORDER BY id DESC LIMIT 300",
            (subdomain,)
        )
        rows = c.fetchall()
    finally:
        conn.close()

    if not rows:
        return jsonify({
            'subdomain': subdomain,
            'error': 'No hay eventos lead_update de este subdominio. '
                     'Revisa que el webhook este conectado en Kommo.',
        }), 404

    vistos = {}
    for row in rows:
        if not row['raw_data']:
            continue
        try:
            data = json.loads(row['raw_data'])
        except (ValueError, TypeError):
            continue
        for i in get_batch_indices(data, 'leads[update]'):
            pref = f'leads[update][{i}]'
            for j in get_batch_indices(data, f'{pref}[custom_fields]'):
                nombre = data.get(f'{pref}[custom_fields][{j}][name]')
                valor  = data.get(f'{pref}[custom_fields][{j}][values][0]')
                if not nombre:
                    continue
                v = vistos.setdefault(nombre, {'campo': nombre, 'veces': 0, 'ejemplo': None,
                                               'parece_fecha': False})
                v['veces'] += 1
                if valor and v['ejemplo'] is None:
                    v['ejemplo'] = str(valor)[:40]
                    # Un epoch de 10 digitos es lo que guardan los campos de fecha.
                    if str(valor).isdigit() and len(str(valor)) == 10:
                        v['parece_fecha'] = True
                        try:
                            v['ejemplo_legible'] = datetime.utcfromtimestamp(int(valor)).strftime('%Y-%m-%d %H:%M UTC')
                        except (ValueError, OSError):
                            pass

    campos = sorted(vistos.values(), key=lambda x: (not x['parece_fecha'], -x['veces']))
    return jsonify({
        'subdomain':           subdomain,
        'configurado_en_pulse': subdomain in PULSE_CONFIG,
        'eventos_revisados':   len(rows),
        'campos_encontrados':  len(campos),
        'candidatos_a_fecha':  [c for c in campos if c['parece_fecha']],
        'todos_los_campos':    campos,
    })

@app.route('/health/desconocidos')
@token_requerido
def health_desconocidos():
    """Que traen los POST que el webhook recibe y no reconoce.

    Se guardan con tipo_evento='desconocido'. Este endpoint agrupa sus claves
    por PATRON (los indices se reemplazan por [n]) para ver de que tipo de
    evento se trata, con un valor de ejemplo de cada una.

    La pregunta que buscamos responder: si alguno de estos es el mensaje
    SALIENTE del asesor. Todo lo que falta para medir bien —la hora exacta de
    la respuesta y quien contesto— depende de ese dato, y hasta ahora se dio por
    hecho que Kommo no lo manda.

    OJO con leer las cantidades como volumen. Desde el arreglo del disco
    (31/08/2026) solo se guardan los primeros EJEMPLOS_POR_FORMA de cada forma:
    'veces' dice cuantos EJEMPLOS tenemos, no cuantos llegaron. El total que
    llega y se descarta esta en /health/carga, en eventos_no_guardados."""
    subdomain = request.args.get('subdomain', '').strip()
    try:
        limite = min(int(request.args.get('limite', 300)), 3000)
    except ValueError:
        limite = 300

    conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        q = "SELECT subdomain, raw_data FROM eventos WHERE tipo_evento = 'desconocido'"
        params = []
        if subdomain:
            q += ' AND subdomain = %s'
            params.append(subdomain)
        q += ' ORDER BY id DESC LIMIT %s'
        params.append(limite)
        c.execute(q, params)
        rows = c.fetchall()
    finally:
        conn.close()

    if not rows:
        return jsonify({
            'payloads': 0,
            'nota': 'Todavia no se guardo ninguno. Empiezan a guardarse recien '
                    'desde este deploy; antes solo se logueaban y se perdian.',
        })

    patrones = defaultdict(lambda: {'veces': 0, 'ejemplo': None})
    por_sub  = defaultdict(int)
    firmas   = defaultdict(int)
    for row in rows:
        por_sub[row['subdomain']] += 1
        if not row['raw_data']:
            continue
        try:
            data = json.loads(row['raw_data'])
        except (ValueError, TypeError):
            continue
        claves = set()
        for k, v in data.items():
            p = re.sub(r'\[\d+\]', '[n]', k)
            claves.add(p)
            e = patrones[p]
            e['veces'] += 1
            if e['ejemplo'] is None and v not in (None, ''):
                e['ejemplo'] = str(v)[:60]
        # La firma (raiz de las claves) dice de que tipo de evento se trata.
        raices = sorted({p.split('[')[0] for p in claves})
        firmas['+'.join(raices)] += 1

    orden = sorted(patrones.items(), key=lambda kv: -kv[1]['veces'])
    return jsonify({
        'payloads':            len(rows),
        'por_subdominio':      dict(por_sub),
        'tipos_de_evento':     dict(sorted(firmas.items(), key=lambda kv: -kv[1])),
        'hay_mensajes':        any('message' in p for p in patrones),
        'claves': [
            {'patron': p, 'veces': d['veces'], 'ejemplo': d['ejemplo']}
            for p, d in orden[:60]
        ],
    })

@app.route('/health/primer-evento')
def health_primer_evento():
    """Muestra el evento con el timestamp mas antiguo por subdominio,
    crudo, para verificar que 'fecha_minima' no este mal calculada."""
    subdomain = request.args.get('subdomain', '').strip()
    conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        query = 'SELECT id, subdomain, tipo_evento, lead_id, timestamp, capturado_at FROM eventos WHERE timestamp IS NOT NULL'
        params = []
        if subdomain:
            query += ' AND subdomain = %s'
            params.append(subdomain)
        query += ' ORDER BY timestamp ASC LIMIT 5'
        c.execute(query, params)
        rows = [dict(r) for r in c.fetchall()]
    finally:
        conn.close()
    for r in rows:
        r['timestamp_fecha_utc'] = datetime.utcfromtimestamp(r['timestamp']).isoformat() if r['timestamp'] else None
    return jsonify(rows)

@app.route('/health/campos')
def health_campos():
    """Verifica que los nombres de campo custom configurados por cliente
    (PULSE_CONFIG[...]['campos']) realmente aparezcan en eventos recientes.
    Sin esto, un typo o un cliente renombrando un campo en Kommo pasa
    desapercibido hasta que alguien nota un numero raro en el dashboard."""
    resultados = {}
    conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        for subdomain in PULSE_CONFIG:
            campos = campos_de(subdomain)
            c.execute(
                "SELECT raw_data FROM eventos WHERE subdomain = %s AND tipo_evento = 'lead_update' ORDER BY id DESC LIMIT 200",
                (subdomain,)
            )
            rows = c.fetchall()
            ok_cliente = False
            ok_asesor = False
            for row in rows:
                if not row['raw_data']:
                    continue
                data = json.loads(row['raw_data'])
                # Revisar todos los leads del batch, no solo el [0]: si el
                # primero no trae los campos, mirar solo ese indice reporta
                # "campo no encontrado" cuando en realidad si esta llegando.
                for i in get_batch_indices(data, 'leads[update]'):
                    prefix = f'leads[update][{i}]'
                    if not ok_cliente and get_custom_field(data, prefix, campos['cliente']) is not None:
                        ok_cliente = True
                    if not ok_asesor and get_custom_field(data, prefix, campos['asesor']) is not None:
                        ok_asesor = True
                if ok_cliente and ok_asesor:
                    break
            c.execute(
                '''SELECT COUNT(*) AS total, COUNT(DISTINCT (lead_id, f_ult_msj_cliente)) AS distintos
                   FROM tiempos_respuesta WHERE subdomain = %s''',
                (subdomain,)
            )
            dup = c.fetchone()
            resultados[subdomain] = {
                'eventos_revisados': len(rows),
                'campo_cliente': campos['cliente'],
                'campo_cliente_encontrado': ok_cliente,
                'campo_asesor': campos['asesor'],
                'campo_asesor_encontrado': ok_asesor,
                'fecha_minima': _fecha_minima(subdomain),
                'tiempos_respuesta_total': dup['total'],
                'tiempos_respuesta_distintos': dup['distintos'],
                'duplicados_por_rafaga': dup['total'] - dup['distintos'],
                'ok': ok_cliente and ok_asesor,
            }
    finally:
        conn.close()
    return jsonify({
        'ok': all(r['ok'] for r in resultados.values()),
        'subdominios': resultados,
    })

def _pctl(valores, p):
    """Percentil por rango mas cercano. Suficiente para un diagnostico;
    no interpola como el percentil 'exacto'."""
    if not valores:
        return 0
    s = sorted(valores)
    k = max(0, min(len(s) - 1, int(round((p / 100.0) * (len(s) - 1)))))
    return s[k]

def _reconstruir_turnos(msjs_cliente, respuestas, tz_offset, h_ini, h_fin, dias_lab):
    """Arma los turnos cliente->asesor y compara, para cada uno, la espera REAL
    (desde el PRIMER mensaje del cliente sin responder) contra lo que mide Pulse
    hoy (desde el ULTIMO mensaje antes de la respuesta).

    Kommo solo manda webhook de los mensajes ENTRANTES, asi que la hora de la
    respuesta del asesor no esta en 'eventos'. Se toma de f_ult_msj_asesor en
    'tiempos_respuesta', que es justamente el campo que alimenta el dashboard.

    Para cada respuesta del asesor, la espera empezo en el primer mensaje del
    cliente posterior a la respuesta ANTERIOR de ese lead. Ambas medidas usan
    tiempo efectivo (descontando horas no laborables) y se descartan las
    reactivaciones, para que sean comparables con /pulse/data.

    Solo se miden las respuestas POSTERIORES al primer mensaje que capturamos
    de ese lead. Antes de eso no estabamos escuchando, asi que no se puede
    saber si habia alguien esperando; contarlas como "el asesor respondio al
    vacio" inventa un problema que no existe.

    Devuelve (turnos, descartes), donde descartes separa los motivos en vez de
    sumarlos en un solo numero: son causas distintas y llevan a acciones
    opuestas.

    msjs_cliente: iterable de {'lead_id', 'ts'} (solo entrantes)
    respuestas:   iterable de {'lead_id', 'ts', 'inicio_pulse'}, donde
                  inicio_pulse es desde cuando mide el dashboard hoy"""
    msgs_por_lead = defaultdict(list)
    for m in msjs_cliente:
        if m['lead_id'] and m['ts']:
            msgs_por_lead[str(m['lead_id'])].append(m['ts'])

    # Se guarda tambien desde cuando mide el dashboard para cada respuesta, que
    # es lo unico contra lo que tiene sentido compararse.
    resp_por_lead = defaultdict(dict)
    for r in respuestas:
        if r['lead_id'] and r['ts']:
            resp_por_lead[str(r['lead_id'])][r['ts']] = r.get('inicio_pulse')

    turnos = []
    descartes = Counter()
    for lead_id, resp in resp_por_lead.items():
        msgs = sorted(set(msgs_por_lead.get(lead_id, ())))
        if not msgs:
            # Nunca capturamos un mensaje de este lead. No es que el asesor
            # respondiera al vacio: es que no estabamos escuchando.
            descartes['lead_sin_mensajes_capturados'] += len(resp)
            continue

        piso = msgs[0]
        anterior = None
        for a in sorted(resp):
            if a < piso:
                # La regla de Juan: una espera que empezo antes de nuestro
                # primer mensaje de ese lead no se puede medir ni juzgar.
                # Contarla como "nadie esperaba" inventaba un problema que no
                # existe, y era el grueso del hueco en gruporegalado.
                descartes['antes_de_nuestro_primer_mensaje'] += 1
                continue

            lo = bisect.bisect_right(msgs, anterior) if anterior is not None else 0
            # bisect_right y no left: Kommo redondea estos campos a minutos, asi
            # que un mensaje y una respuesta del mismo minuto no se pueden
            # ordenar. Dejarlo afuera lo contaba como "nadie esperaba"; contarlo
            # como espera de casi cero se acerca mas a lo que paso.
            hi = bisect.bisect_right(msgs, a)
            anterior = a
            if lo >= hi:
                # Aca si: el asesor escribio sin que hubiera nadie esperando.
                descartes['sin_nadie_esperando'] += 1
                continue

            primero, ultimo = msgs[lo], msgs[hi - 1]
            if a - primero > GAP_REACTIVACION_SEG:
                descartes['reactivaciones'] += 1
                continue

            real = _calc_tiempo_efectivo(primero, a, tz_offset, h_ini, h_fin, dias_lab)
            # Lo que muestra el dashboard HOY. Sale de LEAST(f_primer_msj_cliente,
            # f_ult_msj_cliente): donde el backfill calculo el primer mensaje sin
            # responder, ya mide lo mismo que 'real'. Antes esto se calculaba
            # siempre desde el ULTIMO mensaje, o sea contra una version del
            # calculo que ya no existe, y el endpoint reportaba como pendiente
            # un sesgo que estaba corregido.
            # None = el dashboard no muestra esta respuesta (no paso sus
            # filtros). Se mide igual la espera real, pero no se la compara
            # contra un numero que nadie ve.
            inicio_pulse = resp[a]
            pulse = (_calc_tiempo_efectivo(inicio_pulse, a, tz_offset, h_ini, h_fin, dias_lab)
                     if inicio_pulse else None)
            turnos.append({
                'lead_id':      lead_id,
                'msjs_cliente': hi - lo,
                'real_seg':     real,
                'pulse_seg':    pulse,
                'sesgo_seg':    (real - pulse) if pulse is not None else None,
            })
    return turnos, dict(descartes)

def _turnos_de_mensajes(entrantes, salientes, autos=None):
    """Arma los turnos cliente -> respuesta a partir de los mensajes REALES.

    Un turno empieza con el primer mensaje del cliente que quedo sin contestar
    y termina con el primer mensaje saliente posterior. Los mensajes que el
    cliente encadena mientras espera NO reinician el reloj: si escribe 10:00,
    10:05 y 10:10 y le contestan 10:12, espero 12 minutos, no 2.

    Es la diferencia de fondo con el calculo viejo. 'F ult msj cliente' guarda
    el ULTIMO mensaje, asi que medir desde ahi subestima la espera; y como cada
    respuesta pisa la anterior, de un lead con 7 respuestas quedaba 1 sola.

    NO se decide si el que contesto es un bot o una persona: se devuelve el
    nombre tal cual y cada uno es una fila del ranking. Eso evita tener que
    adivinar que es 'WhatsApp Business', que son 538 mensajes en tucoytico.

    entrantes: [(lead_id, ts)]   salientes: [(lead_id, ts, autor, user_id)]

    'auto' marca los turnos que cerro un bot. No se descartan aca: el ranking
    los muestra como una fila propia, que es como se pidio. Los descarta despues
    quien calcula el numero grande."""
    autos = autos or set()
    por_lead = defaultdict(lambda: {'ent': [], 'sal': []})
    for lead_id, ts in entrantes:
        por_lead[lead_id]['ent'].append(ts)
    # El 5o campo es el id del mensaje. Sirve para armar el link que abre la
    # conversacion EN esa respuesta y no al final. Los que llaman sin el siguen
    # andando: el link se degrada al lead, como antes.
    for fila in salientes:
        lead_id, ts, autor, uid = fila[:4]
        msg_id = fila[4] if len(fila) > 4 else None
        por_lead[lead_id]['sal'].append((ts, autor, uid, msg_id))

    turnos = []
    for lead_id, m in por_lead.items():
        if not m['sal']:
            continue
        ent = sorted(m['ent'])
        sal = sorted(m['sal'])
        # Piso de captura: una respuesta anterior al primer mensaje que
        # guardamos contesta algo que nunca vimos. Medirla daria una espera
        # inventada, asi que se descarta.
        if not ent:
            continue
        piso = ent[0]
        i = 0
        # DOS esperas pendientes (revision del 26/09). Con una sola, el saludo
        # del bot cerraba el turno y la respuesta de la persona que venia
        # despues no generaba ninguno: cliente 10:00, bot 10:00:04, asesor
        # 10:10 daba un turno del bot y cero humanos. En tucoytico el bot abre
        # 505 de 1.215 turnos, asi que esas atenciones faltaban de la mediana.
        #   esperando_alguien  primer mensaje sin NINGUNA respuesta: la mide
        #                      el turno del bot, que sigue en el ranking.
        #   esperando_persona  primer mensaje sin respuesta de una PERSONA: el
        #                      bot no la cierra.
        esperando_alguien = esperando_persona = None
        for ts_sal, autor, uid, msg_id in sal:
            if ts_sal < piso:
                continue
            while i < len(ent) and ent[i] <= ts_sal:
                if esperando_alguien is None:
                    esperando_alguien = ent[i]
                if esperando_persona is None:
                    esperando_persona = ent[i]
                i += 1
            es_auto = (autor or '') in autos
            esperando = esperando_alguien if es_auto else esperando_persona
            if esperando is None:
                continue          # respuesta sin mensaje previo del cliente
            if es_auto:
                esperando_alguien = None
            else:
                esperando_alguien = esperando_persona = None
            turnos.append({
                'lead_id': lead_id,
                'inicio':  esperando,
                'fin':     ts_sal,
                'seg':     ts_sal - esperando,
                # Normalizado contra nuestra lista para que el mismo asesor no
                # aparezca dos veces por una tilde. Ver nombre_de_remitente.
                'autor':   nombre_de_remitente(uid, autor) or f'usuario {uid}',
                'user_id': uid,
                # 'auto' se decide con el nombre ORIGINAL del mensaje: es el
                # que figura en REMITENTES_AUTOMATICOS.
                'auto':    es_auto,
                # El mensaje que CERRO la espera. Con esto el link del tablero
                # abre la conversacion parada en esa respuesta.
                'msg_id':  msg_id,
            })
    return turnos

@app.route('/health/comparar-calculo')
@token_requerido
def health_comparar_calculo():
    """Compara el calculo VIEJO contra el NUEVO sobre el mismo periodo.

    El viejo sale de los campos de fecha de Kommo ('F ult msj cliente' /
    'F ult msj enviado'), que guardan un solo valor y se truncan a minutos.
    El nuevo sale de los mensajes que atrapa el webhook, con segundos exactos
    y todos los turnos, no solo el ultimo.

    Se mide antes de cambiar el dashboard porque los numeros se van a mover y
    hay que poder explicar cuanto y por que. Comparar en segundos crudos, que
    es lo que guarda 'tiempos_respuesta': el descuento de horario laboral se
    aplica despues y por igual a los dos, asi que no afecta la comparacion.

    La ventana arranca donde arrancan los salientes de esa cuenta: antes de eso
    el metodo nuevo no tiene con que medir.

    Solo lee."""
    subdomain = request.args.get('subdomain', '').strip()
    if subdomain not in PULSE_CONFIG:
        return jsonify({'error': 'subdomain invalido', 'validos': list(PULSE_CONFIG)}), 400

    conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute('SELECT MIN(ts) AS desde FROM mensajes_asesor WHERE subdomain = %s',
                  (subdomain,))
        fila = c.fetchone()
        desde = fila['desde'] if fila else None
        if not desde:
            return jsonify({
                'subdomain': subdomain,
                'error': 'esta cuenta no tiene mensajes salientes todavia',
                'como_arreglarlo': 'suscribirla a add_outgoing_message con '
                                   'scripts/suscribir_salientes.py',
            })
        try:
            desde = int(request.args.get('desde', desde))
        except ValueError:
            pass

        c.execute('SELECT lead_id, ts FROM mensajes_cliente '
                  'WHERE subdomain = %s AND ts >= %s', (subdomain, desde))
        entrantes = [(r['lead_id'], r['ts']) for r in c.fetchall()]

        c.execute('SELECT lead_id, ts, autor_nombre, user_id FROM mensajes_asesor '
                  'WHERE subdomain = %s AND ts >= %s AND lead_id IS NOT NULL',
                  (subdomain, desde))
        salientes = [(r['lead_id'], r['ts'], r['autor_nombre'], r['user_id'])
                     for r in c.fetchall()]

        # El calculo viejo, acotado a la MISMA ventana.
        c.execute('SELECT lead_id, tiempo_respuesta_seg FROM tiempos_respuesta '
                  'WHERE subdomain = %s AND f_ult_msj_asesor >= %s '
                  'AND tiempo_respuesta_seg IS NOT NULL', (subdomain, desde))
        viejo = [dict(r) for r in c.fetchall()]
    finally:
        conn.close()

    turnos = _turnos_de_mensajes(entrantes, salientes, remitentes_auto_de(subdomain))

    def resumen(segs):
        segs = sorted(s for s in segs if s is not None and s >= 0)
        if not segs:
            return None
        return {
            'n':       len(segs),
            'mediana': _pctl(segs, 50),
            'p90':     _pctl(segs, 90),
            'maximo':  segs[-1],
        }

    # Por quien contesto. Esta es la vista que pidio el usuario: el bot no se
    # filtra, se muestra como una fila mas y se ve su volumen y su velocidad.
    por_autor = defaultdict(list)
    for t in turnos:
        por_autor[t['autor']].append(t['seg'])
    ranking = sorted(
        ({'autor': a, **(resumen(s) or {})} for a, s in por_autor.items()),
        key=lambda r: -(r.get('n') or 0))

    tz = PULSE_CONFIG.get(subdomain, {}).get('tz_offset', 0)
    return jsonify({
        'subdomain': subdomain,
        'ventana_desde': (datetime.utcfromtimestamp(desde)
                          + timedelta(hours=tz)).strftime('%d/%m/%Y %H:%M'),
        'metodo_viejo_campos_de_fecha': {
            **(resumen([r['tiempo_respuesta_seg'] for r in viejo]) or {}),
            'leads': len({r['lead_id'] for r in viejo}),
        },
        'metodo_nuevo_mensajes_reales': {
            **(resumen([t['seg'] for t in turnos]) or {}),
            'leads': len({t['lead_id'] for t in turnos}),
        },
        # Lo mismo sacando al bot que saluda, para ver cuanto lo arrastra hacia
        # abajo. Es la decision que hay que tomar sobre el numero grande.
        'metodo_nuevo_solo_personas': resumen(
            [t['seg'] for t in turnos if not t['auto']]),
        'remitentes_tratados_como_bot': sorted(remitentes_auto_de(subdomain)),
        'quien_contesto': ranking,
        'nota': 'Segundos crudos, sin descuento de horario laboral: se aplica '
                'igual a los dos metodos y no cambia la comparacion.',
    })

@app.route('/health/inventario')
@token_requerido
def health_inventario():
    """Que capturamos de verdad, por cuenta: que manda Kommo y que guardamos.

    Son dos cosas distintas y conviene verlas juntas. Kommo manda decenas de
    claves por evento; de esas usamos unas pocas, y el resto queda solo dentro
    del JSON de 'eventos'. Sin este inventario la unica forma de saberlo es
    leer el codigo.

    Tres secciones:

      llega_de_kommo   las claves de cada tipo de evento, con los indices
                       normalizados a [n] y un valor de ejemplo. Sale de los
                       payloads reales de ESA cuenta, no de la documentacion:
                       cada cuenta nombra distinto sus campos custom y activa
                       distintos canales.
      guardamos        las columnas de nuestras tablas, leidas del catalogo de
                       Postgres para que no se desactualicen con el codigo.
      un_lead          un lead concreto con todo lo que tenemos de el. Si no se
                       pasa lead_id se elige el ultimo que haya respondido un
                       asesor, que es el caso que interesa mirar.

    Solo lee."""
    subdomain = request.args.get('subdomain', '').strip()
    if subdomain not in PULSE_CONFIG:
        return jsonify({'error': 'subdomain invalido', 'validos': list(PULSE_CONFIG)}), 400
    lead_id = request.args.get('lead_id', '').strip()
    try:
        por_tipo = min(int(request.args.get('muestra', 120)), 400)
    except ValueError:
        por_tipo = 120

    tz = PULSE_CONFIG[subdomain].get('tz_offset', 0)
    def local(ts):
        try:
            return (datetime.utcfromtimestamp(int(ts))
                    + timedelta(hours=tz)).strftime('%d/%m/%Y %H:%M:%S')
        except (TypeError, ValueError, OSError):
            return None

    conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)

        # --- 1. Que llega de Kommo -------------------------------------------
        c.execute('SELECT tipo_evento, COUNT(*) AS n FROM eventos '
                  'WHERE subdomain = %s GROUP BY tipo_evento ORDER BY n DESC',
                  (subdomain,))
        totales = {r['tipo_evento']: r['n'] for r in c.fetchall()}

        llega = {}
        for tipo in totales:
            c.execute("SELECT raw_data FROM eventos WHERE subdomain = %s "
                      "AND tipo_evento = %s ORDER BY id DESC LIMIT %s",
                      (subdomain, tipo, por_tipo))
            patrones = defaultdict(lambda: {'veces': 0, 'ejemplo': None})
            leidos = 0
            for row in c.fetchall():
                try:
                    data = json.loads(row['raw_data'] or '{}')
                except (ValueError, TypeError):
                    continue
                leidos += 1
                for k, v in data.items():
                    p = re.sub(r'\[\d+\]', '[n]', k)
                    e = patrones[p]
                    e['veces'] += 1
                    if e['ejemplo'] is None and v not in (None, ''):
                        e['ejemplo'] = str(v)[:70]
            llega[tipo] = {
                'eventos_guardados': totales[tipo],
                'payloads_leidos':   leidos,
                'claves': [
                    {'campo': p, 'en_payloads': d['veces'], 'ejemplo': d['ejemplo']}
                    for p, d in sorted(patrones.items(), key=lambda kv: -kv[1]['veces'])
                ],
            }

        # --- 2. Que guardamos nosotros ---------------------------------------
        # Del catalogo de Postgres y no de una lista escrita a mano: una lista
        # escrita a mano se desactualiza en el primer ALTER TABLE.
        c.execute("""
            SELECT table_name, column_name, data_type
              FROM information_schema.columns
             WHERE table_schema = 'public'
               AND table_name IN ('eventos','tiempos_respuesta','mensajes_cliente',
                                  'leads_estado','mensajes_asesor','conversaciones')
             ORDER BY table_name, ordinal_position
        """)
        guardamos = defaultdict(list)
        for r in c.fetchall():
            guardamos[r['table_name']].append(f"{r['column_name']} ({r['data_type']})")

        c.execute("""
            SELECT 'tiempos_respuesta' AS t, COUNT(*) AS n FROM tiempos_respuesta WHERE subdomain=%s
            UNION ALL SELECT 'mensajes_cliente', COUNT(*) FROM mensajes_cliente WHERE subdomain=%s
            UNION ALL SELECT 'mensajes_asesor',  COUNT(*) FROM mensajes_asesor  WHERE subdomain=%s
            UNION ALL SELECT 'leads_estado',     COUNT(*) FROM leads_estado     WHERE subdomain=%s
            UNION ALL SELECT 'conversaciones',   COUNT(*) FROM conversaciones   WHERE subdomain=%s
        """, (subdomain,) * 5)
        filas_por_tabla = {r['t']: r['n'] for r in c.fetchall()}

        # --- 3. Un lead concreto ---------------------------------------------
        if not lead_id:
            # El ultimo que respondio un asesor: es el que tiene las dos
            # mitades del dato, entrante y saliente.
            c.execute('SELECT lead_id FROM mensajes_asesor WHERE subdomain = %s '
                      'AND lead_id IS NOT NULL ORDER BY ts DESC LIMIT 1', (subdomain,))
            f = c.fetchone()
            lead_id = f['lead_id'] if f else None

        lead = None
        if lead_id:
            c.execute('SELECT * FROM leads_estado WHERE subdomain=%s AND lead_id=%s',
                      (subdomain, lead_id))
            estado = c.fetchone()
            c.execute('SELECT COUNT(*) AS n, MIN(ts) AS primero, MAX(ts) AS ultimo '
                      'FROM mensajes_cliente WHERE subdomain=%s AND lead_id=%s',
                      (subdomain, lead_id))
            ent = c.fetchone()
            c.execute('SELECT ts, autor_nombre, user_id, origin, message_type '
                      'FROM mensajes_asesor WHERE subdomain=%s AND lead_id=%s '
                      'ORDER BY ts DESC LIMIT 8', (subdomain, lead_id))
            sal = [dict(r) for r in c.fetchall()]
            c.execute('SELECT COUNT(*) AS n FROM tiempos_respuesta '
                      'WHERE subdomain=%s AND lead_id=%s', (subdomain, lead_id))
            tr = c.fetchone()

            e = dict(estado) if estado else {}
            lead = {
                'lead_id': lead_id,
                'link':    f'https://{subdomain}.kommo.com/leads/detail/{lead_id}',
                'leads_estado': {
                    'lead_nombre':         e.get('lead_nombre'),
                    'responsible_user_id': e.get('responsible_user_id'),
                    'responsable':         nombre_asesor(e.get('responsible_user_id')),
                    'asesor_nombre_campo': e.get('asesor_nombre'),
                    'status_id':           e.get('status_id'),
                    'etapa':               nombre_etapa(subdomain, e.get('pipeline_id'),
                                                        e.get('status_id')),
                    'pipeline_id':         e.get('pipeline_id'),
                    'embudo':              nombre_embudo(subdomain, e.get('pipeline_id')),
                    'f_ult_msj_cliente':   local(e.get('f_ult_msj_cliente')),
                    'f_ult_msj_asesor':    local(e.get('f_ult_msj_asesor')),
                } if estado else 'sin fila en leads_estado',
                'mensajes_del_cliente': {
                    'cuantos': ent['n'],
                    'primero': local(ent['primero']),
                    'ultimo':  local(ent['ultimo']),
                },
                'mensajes_del_asesor': [
                    {'hora': local(s['ts']), 'autor': s['autor_nombre'],
                     'user_id': s['user_id'], 'canal': s['origin'],
                     'tipo': s['message_type'],
                     # Misma regla que el dashboard: por nombre, no por user_id.
                     'automatico': s['autor_nombre'] in remitentes_auto_de(subdomain)}
                    for s in sal
                ],
                'respuestas_medidas_por_los_campos': tr['n'],
            }
    finally:
        conn.close()

    return jsonify({
        'subdomain': subdomain,
        'zona_horaria': f'UTC{tz:+d}',
        'llega_de_kommo': llega,
        'guardamos': {
            'tablas': {t: cols for t, cols in guardamos.items()},
            'filas_de_esta_cuenta': filas_por_tabla,
        },
        'un_lead': lead,
    })

@app.route('/health/atencion')
@token_requerido
def health_atencion():
    """Mide sobre que se puede apoyar el ESTADO DE ATENCION en cada cuenta.

    La idea del doble embudo —el de Kommo mide la venta, este mediria la
    atencion— necesita clasificar cada lead en Nuevo / En cola / Atencion Bot /
    Atendido / Finalizado / Abandono. Antes de escribir esa clasificacion hay
    que saber que hay debajo, porque cambia por cuenta:

      - las 2 cuentas suscritas a salientes pueden decir "contesto una PERSONA"
      - las otras 4 solo tienen el campo de fecha del asesor, que es el mismo
        que en Camara China esta viejo y produce 1.556 falsos "sin responder"

    Tres preguntas concretas que el diseño no puede responder solo:

      1. "En cola" (asignado pero sin escribir) solo existe si asignar es un
         paso real. Si Kommo pone responsable a todos al crear el lead, "En
         cola" y "Nuevo" son el mismo grupo con dos nombres. Se mide con
         'sin_atencion_con_responsable'.
      2. "Atencion IA/Bot" no puede ser "el bot le hablo": el Salesbot saluda a
         todos. Se mide cuantos leads tienen MAS de un mensaje del bot, que es
         la unica señal de que hizo algo mas que saludar.
      3. "Finalizado" depende de que status_id signifiquen cierre, y cada
         cuenta arma su embudo. Se devuelve la distribucion para poder mirarla.

    Solo lee."""
    pedido = request.args.get('subdomain', '').strip()
    subs = [pedido] if pedido else list(PULSE_CONFIG)

    salida = {}
    conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        for sub in subs:
            if sub not in PULSE_CONFIG:
                continue
            c.execute('''
                SELECT COUNT(*) AS leads,
                       COUNT(responsible_user_id) AS con_responsable,
                       COUNT(f_ult_msj_cliente)   AS con_fecha_cliente,
                       COUNT(f_ult_msj_asesor)    AS con_fecha_asesor,
                       COUNT(asesor_nombre)       AS con_campo_asesor
                  FROM leads_estado WHERE subdomain = %s
            ''', (sub,))
            base = dict(c.fetchone() or {})

            # Lo que aportan los salientes reales. Solo existe donde el evento
            # add_outgoing_message esta suscrito.
            c.execute('''
                SELECT COUNT(DISTINCT lead_id) AS leads_con_saliente,
                       COUNT(DISTINCT lead_id) FILTER (WHERE user_id <> 0) AS leads_con_persona,
                       COUNT(DISTINCT lead_id) FILTER (WHERE autor_nombre = 'Salesbot') AS leads_con_salesbot,
                       COUNT(*) AS mensajes
                  FROM mensajes_asesor WHERE subdomain = %s AND lead_id IS NOT NULL
            ''', (sub,))
            sal = dict(c.fetchone() or {})

            # Pregunta 2: el bot saluda a todos, asi que "le hablo el bot" no
            # separa nada. Lo que separa es que haya hablado MAS de una vez.
            c.execute('''
                SELECT n_bot, COUNT(*) AS leads FROM (
                    SELECT lead_id, COUNT(*) AS n_bot
                      FROM mensajes_asesor
                     WHERE subdomain = %s AND user_id = 0 AND lead_id IS NOT NULL
                     GROUP BY lead_id
                ) t GROUP BY n_bot ORDER BY n_bot LIMIT 8
            ''', (sub,))
            bot_por_lead = [dict(r) for r in c.fetchall()]

            # Pregunta 1: de los leads que NADIE atendio todavia, cuantos ya
            # tienen responsable. Si es casi el 100%, asignar es automatico.
            c.execute('''
                SELECT COUNT(*) AS sin_atencion,
                       COUNT(le.responsible_user_id) AS sin_atencion_con_responsable
                  FROM leads_estado le
                 WHERE le.subdomain = %s
                   AND le.f_ult_msj_cliente IS NOT NULL
                   AND NOT EXISTS (
                       SELECT 1 FROM mensajes_asesor ma
                        WHERE ma.subdomain = le.subdomain
                          AND ma.lead_id = le.lead_id
                          AND ma.user_id <> 0)
            ''', (sub,))
            cola = dict(c.fetchone() or {})

            # Pregunta 3: que etapas hay. 142/143 son las de Kommo para
            # ganado/perdido; el resto las arma cada cuenta.
            c.execute('''
                SELECT status_id, COUNT(*) AS leads
                  FROM leads_estado WHERE subdomain = %s AND status_id IS NOT NULL
                 GROUP BY status_id ORDER BY leads DESC LIMIT 12
            ''', (sub,))
            etapas = [dict(r) for r in c.fetchall()]

            leads = base.get('leads') or 0
            def pct(n):
                return round(100.0 * n / leads, 1) if leads else None

            salida[sub] = {
                'leads': leads,
                'fuente_disponible': ('mensajes reales' if sal.get('mensajes')
                                      else 'solo campos de fecha'),
                'cobertura': {
                    'con_responsable':   f"{base.get('con_responsable')} ({pct(base.get('con_responsable') or 0)}%)",
                    'con_fecha_cliente': f"{base.get('con_fecha_cliente')} ({pct(base.get('con_fecha_cliente') or 0)}%)",
                    'con_fecha_asesor':  f"{base.get('con_fecha_asesor')} ({pct(base.get('con_fecha_asesor') or 0)}%)",
                    'con_campo_asesor':  base.get('con_campo_asesor'),
                },
                'salientes': sal,
                'p1_en_cola': {
                    **cola,
                    'pct_de_los_no_atendidos': (
                        round(100.0 * (cola.get('sin_atencion_con_responsable') or 0)
                              / cola['sin_atencion'], 1) if cola.get('sin_atencion') else None),
                    'lectura': 'Si es ~100%, asignar es automatico y "En cola" '
                               'no se distingue de "Nuevo".',
                },
                'p2_bot': {
                    'mensajes_de_bot_por_lead': bot_por_lead,
                    'lectura': 'n_bot = 1 suele ser solo el saludo. Los que '
                               'separan de verdad son los de n_bot >= 2.',
                },
                'p3_etapas': etapas,
            }
    finally:
        conn.close()

    return jsonify(salida)

@app.route('/health/remitentes')
@token_requerido
def health_remitentes():
    """Quien manda los mensajes salientes de una cuenta, y como los trata el
    ranking.

    Existe porque la pregunta "¿este nombre lo capturamos?" ya aparecio tres
    veces y los dos endpoints que la respondian —conversacion y salientes—
    escanean el TEXTO CRUDO de la tabla de eventos, sin indice: en la cuenta
    mas grande son 130.000 filas en siete dias y el pedido se cuelga. Este lee
    mensajes_asesor, que ya esta indexada por (subdomain, lead_id, ts).

    Devuelve la clasificacion con las MISMAS reglas que el ranking, no con una
    copia: si manana cambia sin_puesto, esto cambia solo.

    Con &lead_id= se acota a un lead, que es el caso de "abri esta conversacion
    en Kommo y quiero saber que vimos nosotros"."""
    subdomain = request.args.get('subdomain', '').strip()
    if not subdomain:
        return jsonify({'error': 'falta ?subdomain='}), 400
    lead_id = request.args.get('lead_id', '').strip()

    conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        sql = ('SELECT autor_nombre, user_id, author_type, origin, '
               '       COUNT(*) AS mensajes, '
               '       COUNT(DISTINCT lead_id) AS leads, '
               '       MIN(ts) AS desde, MAX(ts) AS hasta '
               '  FROM mensajes_asesor WHERE subdomain = %s')
        params = [subdomain]
        if lead_id:
            sql += ' AND lead_id = %s'
            params.append(lead_id)
        sql += (' GROUP BY autor_nombre, user_id, author_type, origin'
                ' ORDER BY mensajes DESC LIMIT 60')
        c.execute(sql, params)
        filas = [dict(r) for r in c.fetchall()]
    finally:
        conn.close()

    tz = PULSE_CONFIG.get(subdomain, {}).get('tz_offset', 0)
    # Un nombre es CANAL solo si nunca aparecio con un user_id propio. Si al
    # menos una vez llego identificado, es una persona: es la misma regla que
    # usa _calc_por_asesor y por eso se calcula sobre todas las filas antes de
    # clasificar cada una.
    con_user_id = {f['autor_nombre'] for f in filas if f['user_id']}

    def como_lo_ve_el_ranking(f):
        nombre = f['autor_nombre']
        if nombre in REMITENTES_AUTOMATICOS:
            return 'automático · no compite'
        if not f['user_id'] and nombre not in con_user_id:
            return 'sin identificar · persona, pero Kommo no sabe cual'
        return 'compite en el ranking'

    salida = []
    for f in filas:
        nombre = f['autor_nombre']
        propio = nombre_asesor(f['user_id']) if f['user_id'] else None
        salida.append({
            'nombre_en_el_mensaje': nombre,
            'user_id': f['user_id'],
            # Como sale en pantalla: nuestra lista manda sobre el nombre del
            # mensaje cuando el user_id se conoce.
            'nombre_en_el_tablero': nombre_de_remitente(f['user_id'], nombre),
            'en_pulse_config': bool(propio and not propio.startswith('Usuario ')),
            'author_type': f['author_type'],
            'origin': f['origin'],
            'mensajes': f['mensajes'],
            'leads': f['leads'],
            'primero': _ts_to_local(f['desde'], tz).strftime('%d/%m/%Y %H:%M'),
            'ultimo':  _ts_to_local(f['hasta'], tz).strftime('%d/%m/%Y %H:%M'),
            'lo_trata_como': como_lo_ve_el_ranking(f),
        })

    return jsonify({
        'subdomain': subdomain,
        'lead_id': lead_id or 'todos',
        'como_leerlo': ('user_id 0 y nunca identificado = canal o integracion: '
                        'es atencion real de una persona, pero Kommo registra '
                        'el canal y no quien apreto enviar. '
                        'en_pulse_config false = el nombre no esta en nuestra '
                        'lista, asi que se muestra tal cual lo manda Kommo.'),
        'remitentes': salida,
        'sin_capturar': (not salida),
    })

@app.route('/health/conversacion')
@token_requerido
def health_conversacion():
    """Reconstruye UNA conversacion entera —cliente y asesor— para poder
    compararla contra la pantalla de Kommo.

    Existe porque el hallazgo de los mensajes salientes hay que poder
    verificarlo a mano: se abre el lead en Kommo, se abre esto, y las horas
    tienen que coincidir mensaje por mensaje.

    Los entrantes se buscan por la columna lead_id. Los salientes no se pueden:
    se guardan como tipo_evento='desconocido' con lead_id NULL, asi que hay que
    buscarlos dentro del JSON, por el lead que traen adentro (element_id) o por
    el chat_id/talk_id de la conversacion, que se saca de los entrantes.

    Las horas salen en la zona de la cuenta, no en UTC."""
    subdomain = request.args.get('subdomain', '').strip()
    lead_id   = request.args.get('lead_id', '').strip()
    if not subdomain or not lead_id:
        return jsonify({'error': 'faltan subdomain y lead_id'}), 400
    try:
        limite = min(int(request.args.get('limite', 400)), 2000)
    except ValueError:
        limite = 400

    cfg = PULSE_CONFIG.get(subdomain, {})
    tz  = cfg.get('tz_offset', 0)

    def local(ts):
        try:
            return (datetime.utcfromtimestamp(int(ts))
                    + timedelta(hours=tz)).strftime('%d/%m/%Y %H:%M:%S')
        except (TypeError, ValueError, OSError):
            return None

    conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute(
            "SELECT raw_data FROM eventos WHERE subdomain = %s AND lead_id = %s "
            "AND tipo_evento = 'mensaje' ORDER BY id DESC LIMIT %s",
            (subdomain, lead_id, limite))
        rows_ent = c.fetchall()

        entrantes, chats, talks = [], set(), set()
        for row in rows_ent:
            try:
                data = json.loads(row['raw_data'] or '{}')
            except (ValueError, TypeError):
                continue
            for i in get_batch_indices(data, 'message[add]'):
                p = f'message[add][{i}]'
                if str(data.get(f'{p}[element_id]')) != str(lead_id):
                    continue          # el POST puede traer varios leads
                if data.get(f'{p}[chat_id]'):
                    chats.add(str(data[f'{p}[chat_id]']))
                if data.get(f'{p}[talk_id]'):
                    talks.add(str(data[f'{p}[talk_id]']))
                entrantes.append({
                    'ts':     data.get(f'{p}[created_at]'),
                    'quien':  'CLIENTE',
                    'autor':  data.get(f'{p}[author][name]'),
                    'tipo':   data.get(f'{p}[message_type]'),
                    'canal':  data.get(f'{p}[origin]'),
                    'texto':  (data.get(f'{p}[text]') or '')[:160],
                    'msg_id': data.get(f'{p}[id]'),
                })

        # Un LIKE por el lead y uno por cada chat_id conocido. El LIKE puede
        # traer de mas (el numero puede aparecer en otro campo), asi que
        # despues se confirma parseando el JSON.
        patrones = [f'%{lead_id}%'] + [f'%{cid}%' for cid in list(chats)[:10]]
        c.execute(
            "SELECT raw_data FROM eventos WHERE subdomain = %s "
            "AND tipo_evento = 'desconocido' AND raw_data LIKE ANY(%s) "
            "ORDER BY id DESC LIMIT %s",
            (subdomain, patrones, limite))
        rows_sal = c.fetchall()

        c.execute(
            "SELECT f_ult_msj_cliente, f_ult_msj_asesor, tiempo_respuesta_seg, "
            "responsible_user_id, asesor_nombre FROM tiempos_respuesta "
            "WHERE subdomain = %s AND lead_id = %s ORDER BY f_ult_msj_asesor DESC",
            (subdomain, lead_id))
        medidos = c.fetchall()
    finally:
        conn.close()

    salientes, vistos = [], set()
    for row in rows_sal:
        try:
            data = json.loads(row['raw_data'] or '{}')
        except (ValueError, TypeError):
            continue
        for i in get_batch_indices(data, 'outgoing_message[add]'):
            p = f'outgoing_message[add][{i}]'
            elem = str(data.get(f'{p}[element_id]') or '')
            chat = str(data.get(f'{p}[chat_id]') or '')
            talk = str(data.get(f'{p}[talk_id]') or '')
            if elem == str(lead_id):
                via = 'element_id'
            elif chat and chat in chats:
                via = 'chat_id'
            elif talk and talk in talks:
                via = 'talk_id'
            else:
                continue              # el LIKE lo trajo de casualidad
            mid = data.get(f'{p}[id]')
            if mid in vistos:
                continue
            vistos.add(mid)
            uid = str(data.get(f'{p}[author][user_id]') or '0')
            autor = html.unescape((data.get(f'{p}[author][name]') or '').strip())
            # Por NOMBRE y no por user_id = 0, igual que el dashboard. Con el
            # user_id, 'whatsappWZ' y 'WhatsApp Business' salian como bot: son
            # personas contestando por una integracion, y este endpoint existe
            # justamente para verificar lo que muestra la pantalla. Si los dos
            # clasifican distinto, el diagnostico desmiente al producto.
            salientes.append({
                'ts':      data.get(f'{p}[created_at]'),
                'quien':   'AUTOMATICO' if autor in remitentes_auto_de(subdomain) else 'ASESOR',
                'autor':   (nombre_asesor(uid) if uid.isdigit() and uid != '0'
                            else data.get(f'{p}[author][name]')),
                'user_id': uid,
                'tipo':    data.get(f'{p}[message_type]'),
                'canal':   data.get(f'{p}[origin]'),
                'texto':   (data.get(f'{p}[text]') or '')[:160],
                'msg_id':  mid,
                'vinculado_por': via,
            })

    # Avisos de CONVERSACION (talk[add] / talk[update]) del lead, con todos
    # sus campos menos los ids de chat y contacto. Sirve para ver que manda
    # Kommo cuando alguien toca la conversacion sin escribir —cerrarla,
    # marcarla como contestada— y si eso deja algun rastro en el aviso. El
    # LIKE de arriba ya los trae porque llevan el lead en entity_id.
    avisos_conv, vistos_conv = [], set()
    for row in rows_sal:
        try:
            data = json.loads(row['raw_data'] or '{}')
        except (ValueError, TypeError):
            continue
        for raiz in ('talk[add]', 'talk[update]'):
            for i in get_batch_indices(data, raiz):
                p = f'{raiz}[{i}]'
                if str(data.get(f'{p}[entity_id]') or '') != str(lead_id):
                    continue
                campos = {k[len(p) + 1:-1]: v for k, v in data.items()
                          if k.startswith(p + '[') and not k.endswith(('[chat_id]', '[contact_id]'))}
                clave = (raiz, campos.get('talk_id'), campos.get('updated_at'))
                if clave in vistos_conv:
                    continue
                vistos_conv.add(clave)
                avisos_conv.append({'evento': raiz, 'hora': local(campos.get('updated_at')),
                                    'ts': campos.get('updated_at'), **campos})
    avisos_conv.sort(key=lambda a: int(a['ts'] or 0))

    linea = sorted(entrantes + salientes, key=lambda m: int(m['ts'] or 0))
    for m in linea:
        m['hora'] = local(m['ts'])

    # Tiempo de respuesta real: de cada mensaje del cliente sin contestar hasta
    # el primer mensaje de una PERSONA. Los del bot no cuentan como respuesta.
    turnos, esperando = [], None
    for m in linea:
        if m['quien'] == 'CLIENTE':
            if esperando is None:
                esperando = m
        elif m['quien'] == 'ASESOR' and esperando is not None:
            seg = int(m['ts']) - int(esperando['ts'])
            turnos.append({
                'cliente_escribio': esperando['hora'],
                'asesor_respondio': m['hora'],
                'quien_respondio':  m['autor'],
                'espera_seg':       seg,
                'espera_legible':   f'{seg // 3600}h {(seg % 3600) // 60}m {seg % 60}s',
            })
            esperando = None

    return jsonify({
        'lead': f'https://{subdomain}.kommo.com/leads/detail/{lead_id}',
        'zona_horaria': f'UTC{tz:+d} (todas las horas de abajo)',
        'resumen': {
            'mensajes_del_cliente': len(entrantes),
            'mensajes_del_asesor':  sum(1 for m in linea if m['quien'] == 'ASESOR'),
            'mensajes_del_bot':     sum(1 for m in linea if m['quien'] == 'BOT'),
            'chat_ids': sorted(chats), 'talk_ids': sorted(talks),
        },
        'respuestas_reales_del_asesor': turnos,
        'avisos_de_conversacion': avisos_conv,
        'lo_que_mide_el_dashboard_hoy': [{
            'cliente': local(r['f_ult_msj_cliente']),
            'asesor':  local(r['f_ult_msj_asesor']),
            'seg':     r['tiempo_respuesta_seg'],
            'asesor_nombre': r['asesor_nombre'] or nombre_asesor(r['responsible_user_id']),
        } for r in medidos],
        'conversacion': linea,
    })

@app.route('/health/ventana')
@token_requerido
def health_ventana():
    """Todo lo que Kommo mando de una cuenta entre dos horas, agrupado.

    Sirve para responder "que llego cuando alguien hizo X en Kommo": se toma
    la hora de la accion, se pide la ventana de unos minutos alrededor y se
    ve que tipos de aviso entraron y cuales mencionan el lead o la
    conversacion (?buscar=id). Solo devuelve nombres de campo e ids, nunca
    textos, asi que se puede mirar sin exponer mensajes de clientes.

    Las horas son las de CAPTURA (capturado_at, UTC del servidor), no las del
    evento: es lo que dice cuando nos llego. Antes del 02/09/2026 se guardaba
    todo; desde entonces, de los tipos que no usamos quedan 3 ejemplos por
    forma, asi que una ventana reciente puede verse mas vacia de lo que fue."""
    subdomain = request.args.get('subdomain', '').strip()
    desde = request.args.get('desde', '').strip()
    hasta = request.args.get('hasta', '').strip()
    buscar = request.args.get('buscar', '').strip()
    if subdomain not in PULSE_CONFIG or not desde or not hasta:
        return jsonify({'error': 'faltan subdomain, desde y hasta (ISO, UTC)'}), 400
    SEGUROS = ('id', 'talk_id', 'entity_id', 'entity_type', 'element_id', 'element_type',
               'created_at', 'updated_at', 'date_create', 'last_modified', 'is_in_work',
               'is_read', 'note_type', 'type', 'status', 'action', 'status_id',
               'old_status_id', 'responsible_user_id', 'created_by', 'modified_user_id')
    conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute('SELECT id, tipo_evento, capturado_at, raw_data FROM eventos '
                  'WHERE subdomain = %s AND capturado_at >= %s AND capturado_at < %s '
                  'ORDER BY id LIMIT 3000', (subdomain, desde, hasta))
        rows = c.fetchall()
    finally:
        conn.close()

    por_tipo, por_firma, mencionan = Counter(), Counter(), []
    for row in rows:
        por_tipo[row['tipo_evento']] += 1
        try:
            data = json.loads(row['raw_data'] or '{}')
        except (ValueError, TypeError):
            continue
        raices = sorted({re.sub(r'\[\d+\]', '[n]', k).split('[')[0] + '[' +
                         re.sub(r'\[\d+\]', '[n]', k).split('[')[1]
                         for k in data if '[' in k and not k.startswith('account')})
        firma = '+'.join(raices)
        por_firma[firma] += 1
        if buscar and buscar in (row['raw_data'] or ''):
            campos = {}
            for k, v in data.items():
                hoja = k.rsplit('[', 1)[-1].rstrip(']')
                patron = re.sub(r'\[\d+\]', '[n]', k)
                campos[patron] = v if hoja in SEGUROS else f'<{type(v).__name__} {len(str(v))}>'
            mencionan.append({'capturado_at': row['capturado_at'], 'tipo_evento': row['tipo_evento'],
                              'firma': firma, 'campos': campos})
    return jsonify({
        'subdomain': subdomain, 'desde': desde, 'hasta': hasta,
        'eventos': len(rows), 'tope_alcanzado': len(rows) == 3000,
        'por_tipo': dict(por_tipo.most_common()),
        'por_forma': dict(por_firma.most_common(40)),
        'buscar': buscar or None,
        'mencionan': mencionan[:50],
    })

@app.route('/health/salientes')
@token_requerido
def health_salientes():
    """Los mensajes del ASESOR si llegan, con otro nombre de clave.

    Se dio por hecho durante meses que Kommo no los manda. Lo que pasa es que
    no vienen bajo 'message[add][n]' como los entrantes, sino bajo
    'outgoing_message[add][n]'. _procesar_webhook solo busca el primero, asi
    que todos cayeron en tipo_evento='desconocido' y nunca se miraron: 1.019
    de los ultimos 3.000 desconocidos de tucoytico son mensajes salientes.

    Estan guardados enteros en 'eventos', o sea que se recuperan hacia atras.

    Antes de escribir nada hay que contestar dos cosas, y para eso es este
    endpoint:

      1. QUIEN los manda. Si todos son del bot de bienvenida no sirven para
         medir al asesor. El dato esta en author[type] y author[user_id]:
         user_id = 0 es automatico, distinto de 0 es una persona.
      2. A QUE LEAD pertenecen. Los entrantes traen element_id; los salientes
         no, solo chat_id / talk_id / contact_id. Hay que unirlos por ahi, y
         el puente solo existe si esos ids aparecen tambien en los entrantes,
         que si traen el lead. Eso se mide abajo en 'puente'.

    Solo lee. No escribe ni modifica nada."""
    subdomain = request.args.get('subdomain', '').strip()
    try:
        limite = min(int(request.args.get('limite', 2000)), 8000)
    except ValueError:
        limite = 2000

    conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        # Se filtra por LIKE y se corta por id DESC: son cientos de miles de
        # filas y no hay indice por contenido, asi que se recorre hacia atras
        # desde lo mas nuevo y se para al llegar al limite.
        q = ("SELECT subdomain, raw_data FROM eventos "
             "WHERE tipo_evento = 'desconocido' AND raw_data LIKE %s")
        params = ['%outgoing_message[add]%']
        if subdomain:
            q += ' AND subdomain = %s'
            params.append(subdomain)
        q += ' ORDER BY id DESC LIMIT %s'
        params.append(limite)
        c.execute(q, params)
        rows = c.fetchall()

        q2 = "SELECT raw_data FROM eventos WHERE tipo_evento = 'mensaje'"
        params2 = []
        if subdomain:
            q2 += ' AND subdomain = %s'
            params2.append(subdomain)
        q2 += ' ORDER BY id DESC LIMIT %s'
        params2.append(limite)
        c.execute(q2, params2)
        rows_ent = c.fetchall()
    finally:
        conn.close()

    por_sub    = defaultdict(int)
    autor_tipo = Counter()
    autor_uid  = Counter()
    tipo_msj   = Counter()
    origen     = Counter()
    claves     = Counter()
    talks_out  = set()
    chats_out  = set()
    talks_hum  = set()
    chats_hum  = set()
    humanos    = []
    n_out = n_humanos = con_lead_directo = 0

    for row in rows:
        try:
            data = json.loads(row['raw_data'] or '{}')
        except (ValueError, TypeError):
            continue
        for i in get_batch_indices(data, 'outgoing_message[add]'):
            p = f'outgoing_message[add][{i}]'
            n_out += 1
            por_sub[row['subdomain']] += 1
            for k in data:
                if k.startswith(p):
                    claves[k[len(p):]] += 1
            uid = str(data.get(f'{p}[author][user_id]'))
            autor_tipo[str(data.get(f'{p}[author][type]'))] += 1
            autor_uid[uid] += 1
            tipo_msj[str(data.get(f'{p}[message_type]'))] += 1
            origen[str(data.get(f'{p}[origin]'))] += 1
            if data.get(f'{p}[element_id]') or data.get(f'{p}[entity_id]'):
                con_lead_directo += 1
            talk, chat = data.get(f'{p}[talk_id]'), data.get(f'{p}[chat_id]')
            if talk:
                talks_out.add(str(talk))
            if chat:
                chats_out.add(str(chat))
            # user_id distinto de 0 = lo escribio una persona, no un bot.
            if uid not in ('0', 'None', ''):
                n_humanos += 1
                if talk:
                    talks_hum.add(str(talk))
                if chat:
                    chats_hum.add(str(chat))
                if len(humanos) < 15:
                    humanos.append({
                        'subdomain':   row['subdomain'],
                        'user_id':     uid,
                        'author_type': data.get(f'{p}[author][type]'),
                        # nombre_asesor hace int(): un user_id no numerico
                        # tumbaria el endpoint entero.
                        'autor':       nombre_asesor(uid) if uid.isdigit() else None,
                        'author_name': data.get(f'{p}[author][name]'),
                        'created_at':  data.get(f'{p}[created_at]'),
                        'talk_id':     talk,
                        'chat_id':     chat,
                        'origin':      data.get(f'{p}[origin]'),
                    })

    # El puente: de los entrantes se saca talk_id/chat_id -> lead, porque esos
    # si traen element_id. Si el id del saliente esta en este mapa, el mensaje
    # del asesor se puede pegar a su lead.
    talk_a_lead, chat_a_lead = {}, {}
    for row in rows_ent:
        try:
            data = json.loads(row['raw_data'] or '{}')
        except (ValueError, TypeError):
            continue
        for i in get_batch_indices(data, 'message[add]'):
            p = f'message[add][{i}]'
            lead = data.get(f'{p}[element_id]')
            if not lead:
                continue
            if data.get(f'{p}[talk_id]'):
                talk_a_lead[str(data[f'{p}[talk_id]'])] = str(lead)
            if data.get(f'{p}[chat_id]'):
                chat_a_lead[str(data[f'{p}[chat_id]'])] = str(lead)

    def pct(a, b):
        return round(100.0 * a / b, 1) if b else None

    return jsonify({
        'muestra': {
            'payloads_salientes': len(rows),
            'mensajes_salientes': n_out,
            'payloads_entrantes_para_el_puente': len(rows_ent),
            'limite': limite,
            'subdomain': subdomain or 'todos',
        },
        'por_subdominio': dict(por_sub),
        'quien_lo_mando': {
            'author_type':          dict(autor_tipo.most_common()),
            'author_user_id':       dict(autor_uid.most_common(15)),
            'de_una_persona':       n_humanos,
            'de_una_persona_pct':   pct(n_humanos, n_out),
            'ejemplos':             humanos,
        },
        'trae_el_lead_directo': {
            'con_element_id': con_lead_directo,
            'nota': 'Si es 0, hay que unirlos por talk_id o chat_id.',
        },
        'puente': {
            'talk_id_conocidos_por_entrantes': len(talk_a_lead),
            'chat_id_conocidos_por_entrantes': len(chat_a_lead),
            'talks_salientes':      len(talks_out),
            'talks_que_cruzan':     len(talks_out & set(talk_a_lead)),
            'talks_que_cruzan_pct': pct(len(talks_out & set(talk_a_lead)), len(talks_out)),
            'chats_salientes':      len(chats_out),
            'chats_que_cruzan':     len(chats_out & set(chat_a_lead)),
            'chats_que_cruzan_pct': pct(len(chats_out & set(chat_a_lead)), len(chats_out)),
            'talks_humanos':        len(talks_hum),
            'talks_humanos_que_cruzan': len(talks_hum & set(talk_a_lead)),
            'chats_humanos':        len(chats_hum),
            'chats_humanos_que_cruzan': len(chats_hum & set(chat_a_lead)),
            'nota': 'Las dos muestras son de momentos distintos, asi que un '
                    'cruce bajo aca no prueba que el puente no exista; subir '
                    '"limite" acerca las dos ventanas.',
        },
        'campos_del_saliente': dict(claves.most_common()),
        'message_type': dict(tipo_msj.most_common()),
        'origin': dict(origen.most_common()),
    })

@app.route('/health/sesgo')
def health_sesgo():
    """Mide cuanto SUBESTIMA Pulse la espera real del cliente.

    'F Ult msj cliente' guarda el ULTIMO mensaje del cliente, no el primero
    sin responder. Si el cliente escribe a las 10:00, 10:05 y 10:10, y el
    asesor contesta 10:12, Pulse mide 2 minutos: el cliente espero 12.

    Kommo solo manda webhook de los mensajes ENTRANTES (verificado: 100% de
    los eventos 'mensaje' tienen type=incoming en las 4 cuentas), asi que la
    hora de la respuesta del asesor no esta en 'eventos'. Se combina entonces:
      - de 'mensajes_cliente':  cada mensaje del cliente con su created_at
      - de 'tiempos_respuesta': f_ult_msj_asesor, la hora de la respuesta

    Lee de 'mensajes_cliente' a proposito, no del JSON crudo de 'eventos': es la
    misma tabla que alimenta la metrica corregida, asi que si el diagnostico y
    el dashboard difieren, el problema esta a la vista y no escondido en dos
    caminos distintos que leen lo mismo de dos formas. Requiere haber corrido
    /backfill-mensajes.

    Es de solo lectura. No devuelve nombres de lead ni texto de mensajes, solo
    ids y duraciones."""
    subdomain = request.args.get('subdomain', '').strip()
    if subdomain not in PULSE_CONFIG:
        return jsonify({'error': 'subdomain invalido', 'validos': list(PULSE_CONFIG)}), 400

    cfg = PULSE_CONFIG[subdomain]
    tz_offset    = cfg['tz_offset']
    h_ini, h_fin = cfg['horario']
    dias_lab     = _dias_lab(cfg)

    conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute(
            'SELECT lead_id, ts FROM mensajes_cliente WHERE subdomain = %s',
            (subdomain,)
        )
        entrantes = [dict(r) for r in c.fetchall()]
        # inicio_pulse es la MISMA expresion que usa /pulse/data para saber
        # desde cuando espera el cliente. Sin traerla, la comparacion se hace
        # contra el metodo viejo y el endpoint reporta como pendiente un sesgo
        # que ya se corrigio.
        # inicio_pulse solo se llena para las filas que el dashboard REALMENTE
        # muestra: las mismas condiciones que /pulse/data. Sin ese recorte se
        # colaban filas con f_ult_msj_cliente viejisimo que el dashboard
        # descarta, y el p90 "de Pulse" daba 780 horas — un numero que nadie ve
        # en pantalla.
        c.execute(
            "SELECT DISTINCT ON (lead_id, f_ult_msj_asesor) "
            "       lead_id, f_ult_msj_asesor AS ts, "
            "       CASE WHEN f_ult_msj_cliente IS NOT NULL "
            "             AND f_ult_msj_asesor > f_ult_msj_cliente "
            "             AND f_ult_msj_asesor - f_ult_msj_cliente <= %s "
            "            THEN LEAST(f_primer_msj_cliente, f_ult_msj_cliente) "
            "       END AS inicio_pulse "
            "FROM tiempos_respuesta "
            "WHERE subdomain = %s AND f_ult_msj_asesor IS NOT NULL "
            "ORDER BY lead_id, f_ult_msj_asesor, "
            "         LEAST(f_primer_msj_cliente, f_ult_msj_cliente) ASC",
            (GAP_REACTIVACION_SEG, subdomain)
        )
        respuestas = [dict(r) for r in c.fetchall()]
    finally:
        conn.close()

    base = {
        'subdomain':            subdomain,
        'mensajes_del_cliente': len(entrantes),
        'respuestas_de_asesor': len(respuestas),
    }

    if not entrantes:
        base['se_pudo_reconstruir'] = False
        base['motivo'] = ('No hay filas en mensajes_cliente para este subdominio. '
                          'Corre /backfill-mensajes?subdomain=' + subdomain + ' primero.')
        return jsonify(base)
    if not respuestas:
        base['se_pudo_reconstruir'] = False
        base['motivo'] = 'No hay respuestas de asesor en tiempos_respuesta para este subdominio.'
        return jsonify(base)

    turnos, descartes = _reconstruir_turnos(
        entrantes, respuestas, tz_offset, h_ini, h_fin, dias_lab
    )
    base['no_medibles'] = {
        'antes_de_nuestro_primer_mensaje': descartes.get('antes_de_nuestro_primer_mensaje', 0),
        'lead_sin_mensajes_capturados':    descartes.get('lead_sin_mensajes_capturados', 0),
        'sin_nadie_esperando':             descartes.get('sin_nadie_esperando', 0),
        'reactivaciones':                  descartes.get('reactivaciones', 0),
        'como_leerlo':
            'Las dos primeras son huecos NUESTROS de captura y no dicen nada de la '
            'cuenta: la espera empezo antes de que estuvieramos escuchando. Solo '
            '"sin_nadie_esperando" es un dato real sobre el CRM — el asesor escribio '
            'sin que hubiera nadie esperando respuesta.',
    }

    if not turnos:
        base['se_pudo_reconstruir'] = False
        base['motivo'] = ('Ninguna respuesta del asesor quedo medible. Mira '
                          '"no_medibles" para saber por que.')
        return jsonify(base)

    reales = [t['real_seg'] for t in turnos]
    # La comparacion solo tiene sentido sobre los turnos que el dashboard
    # muestra. El resto se mide igual —cuentan para la espera real— pero no
    # tienen contra que compararse.
    comparables = [t for t in turnos if t['pulse_seg'] is not None]
    pulses   = [t['pulse_seg'] for t in comparables]
    sesgados = [t for t in comparables if t['sesgo_seg'] > 0]
    peores   = sorted(comparables, key=lambda t: t['sesgo_seg'], reverse=True)[:15]

    base.update({
        'se_pudo_reconstruir': True,
        'turnos_analizados': len(turnos),
        'turnos_visibles_en_pulse': len(comparables),
        'turnos_con_sesgo': len(sesgados),
        'pct_turnos_con_sesgo': round(len(sesgados) / len(comparables) * 100, 1) if comparables else 0,
        'espera_real': {
            'promedio': _fmt_seg(round(sum(reales) / len(reales))),
            'mediana':  _fmt_seg(_pctl(reales, 50)),
            'p90':      _fmt_seg(_pctl(reales, 90)),
        },
        # Ojo: 'espera_real' se calcula sobre TODOS los turnos y esto solo sobre
        # los que el dashboard muestra, asi que las dos medianas no salen del
        # mismo conjunto. Para comparar hay que mirar 'subestimacion', que va
        # turno contra turno.
        'lo_que_mide_pulse_hoy': {
            'promedio': _fmt_seg(round(sum(pulses) / len(pulses))) if pulses else None,
            'mediana':  _fmt_seg(_pctl(pulses, 50)) if pulses else None,
            'p90':      _fmt_seg(_pctl(pulses, 90)) if pulses else None,
        },
        'subestimacion': {
            'promedio': _fmt_seg(round(sum(t['sesgo_seg'] for t in comparables) / len(comparables))) if comparables else None,
            'p90':      _fmt_seg(_pctl([t['sesgo_seg'] for t in comparables], 90)) if comparables else None,
            'peor':     _fmt_seg(max(t['sesgo_seg'] for t in comparables)) if comparables else None,
        },
        'peores_casos': [
            {
                'lead_id':      t['lead_id'],
                'msjs_cliente': t['msjs_cliente'],
                'espera_real':  _fmt_seg(t['real_seg']),
                'pulse_dice':   _fmt_seg(t['pulse_seg']),
            }
            for t in peores
        ],
    })
    return jsonify(base)

# ========================
# PULSE
# ========================
DIAS_LABEL = ['Lun', 'Mar', 'Mié', 'Jue', 'Vie', 'Sáb', 'Dom']

# Si la brecha entre el ultimo mensaje del cliente y la respuesta del asesor
# supera esto, no es una "respuesta" real sino una reactivacion de un lead
# abandonado (ej. asesor le escribe 600 dias despues) y no debe contar en
# las metricas de tiempo de respuesta.
GAP_REACTIVACION_SEG = 3 * 86400

def _ts_to_local(ts, tz_offset):
    return datetime.utcfromtimestamp(ts) + timedelta(hours=tz_offset)

def _local_date_to_ts(date_str, tz_offset):
    dt = datetime.strptime(date_str, '%Y-%m-%d')
    return calendar.timegm((dt - timedelta(hours=tz_offset)).timetuple())

def _fmt_horario(h_ini, h_fin):
    def fh(h):
        if h == 0: return '12:00 AM'
        if h < 12: return f'{h}:00 AM'
        if h == 12: return '12:00 PM'
        return f'{h - 12}:00 PM'
    return f'{fh(h_ini)} – {fh(h_fin)}'

def _fmt_seg(seg):
    if seg <= 0: return '< 1 min'
    if seg < 60: return f'{seg}s'
    if seg < 3600:
        m, s = seg // 60, seg % 60
        return f'{m}m {s}s' if s else f'{m}m'
    h, m = seg // 3600, (seg % 3600) // 60
    return f'{h}h {m}m' if m else f'{h}h'

# Horario distinto segun el dia (04/11, Ecoambiental: sabado y domingo de 9 a
# 12). Si la cuenta tiene 'horario_por_dia', dias_lab deja de ser una lista y
# pasa a ser {dia: (apertura, cierre)}; las funciones de abajo aceptan las dos
# formas, asi las cuentas con un solo horario no cambian en nada.
def _dias_lab(cfg):
    dias = cfg.get('dias_laborables', [0, 1, 2, 3, 4, 5, 6])
    por_dia = cfg.get('horario_por_dia')
    if not por_dia:
        return dias
    h = tuple(cfg.get('horario', (0, 24)))
    return {d: tuple(por_dia.get(d, h)) for d in dias}

def _horas_del_dia(dia, hora_ini, hora_fin, dias_lab):
    """(apertura, cierre) de ese dia de la semana, o None si no se atiende."""
    if isinstance(dias_lab, dict):
        return dias_lab.get(dia)
    return (hora_ini, hora_fin) if dia in dias_lab else None

def _next_work_moment(dt, hora_ini, hora_fin, dias_lab):
    # Dentro del horario se devuelve el MISMO instante, con sus segundos. Antes
    # se truncaba al minuto siempre: un mensaje de las 10:00:50 contestado a
    # las 10:01:00 medía 60 s en vez de 10 (revision del 26/09). Solo se
    # redondea al construir una apertura, que empieza en punto.
    h = _horas_del_dia(dt.weekday(), hora_ini, hora_fin, dias_lab)
    if h and h[0] <= dt.hour < h[1]:
        return dt
    if h and dt.hour < h[0]:
        return dt.replace(hour=h[0], minute=0, second=0, microsecond=0)
    next_d = dt + timedelta(days=1)
    while not _horas_del_dia(next_d.weekday(), hora_ini, hora_fin, dias_lab):
        next_d += timedelta(days=1)
    h = _horas_del_dia(next_d.weekday(), hora_ini, hora_fin, dias_lab)
    return next_d.replace(hour=h[0], minute=0, second=0, microsecond=0)

def _work_seconds_between(dt_start, dt_end, hora_ini, hora_fin, dias_lab):
    if dt_start >= dt_end:
        return 0
    total = 0.0
    current = dt_start
    while current < dt_end:
        h = _horas_del_dia(current.weekday(), hora_ini, hora_fin, dias_lab)
        if h:
            ws = current.replace(hour=h[0], minute=0, second=0, microsecond=0)
            we = current.replace(hour=h[1], minute=0, second=0, microsecond=0)
            ps = max(current, ws)
            pe = min(dt_end, we)
            if ps < pe:
                total += (pe - ps).total_seconds()
        current = (current + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    return int(total)

def _calc_tiempo_efectivo(ts_cliente, ts_asesor, tz_offset, hora_ini, hora_fin, dias_lab):
    dt_cliente = _ts_to_local(ts_cliente, tz_offset)
    dt_asesor  = _ts_to_local(ts_asesor,  tz_offset)
    dt_inicio  = _next_work_moment(dt_cliente, hora_ini, hora_fin, dias_lab)
    if dt_asesor <= dt_inicio:
        return 0
    return _work_seconds_between(dt_inicio, dt_asesor, hora_ini, hora_fin, dias_lab)

def _en_horario_laboral(dt, hora_ini, hora_fin, dias_lab):
    h = _horas_del_dia(dt.weekday(), hora_ini, hora_fin, dias_lab)
    return bool(h) and h[0] <= dt.hour < h[1]

def _fmt_horario_cuenta(cfg):
    """(horario, dias) para el encabezado. Con un solo horario es lo de
    siempre, "8:00 AM – 6:00 PM" y "Lun a Vie"; con horario por dia, cada
    grupo de dias con sus horas: "Lun a Vie 9:00 AM – 7:00 PM" y "Sáb y Dom
    9:00 AM – 12:00 PM"."""
    h_ini, h_fin = cfg['horario']
    dias_lab = _dias_lab(cfg)
    if not isinstance(dias_lab, dict):
        return _fmt_horario(h_ini, h_fin), _fmt_dias(dias_lab)
    grupos = {}
    for d in sorted(dias_lab):
        grupos.setdefault(dias_lab[d], []).append(d)
    if len(grupos) == 1:
        return _fmt_horario(*next(iter(grupos))), _fmt_dias(dias_lab)
    textos = [f'{_fmt_dias(ds)} {_fmt_horario(*h)}' for h, ds in grupos.items()]
    return textos[0], ' · '.join(textos[1:])

def _pct_enteros(cuentas, total):
    """Porcentajes ENTEROS que suman exactamente 100.

    El decimo de punto porcentual nunca cambio una decision, y ademas promete
    una exactitud que no tenemos: la mediana de alguien con 17 respuestas tiene
    un intervalo de confianza que cubre medio conjunto de sus datos. Decir
    "31.7%" al lado de eso es decorativo, no preciso.

    Pero redondear cada franja por separado NO suma 100: 31.7 + 15.0 + 13.0 +
    38.5 se convierte en 32 + 15 + 13 + 39 = 99, y quien lee las cuatro las
    suma. Se reparte por resto mayor —se trunca todo y las unidades que faltan
    van a los que quedaron mas cerca de subir—, que es lo que garantiza el 100
    exacto. De paso la tira del ranking, que dibuja estos mismos numeros como
    anchos, cierra justo en el borde.
    """
    if not total:
        return [0] * len(cuentas)
    exactos = [c / total * 100 for c in cuentas]
    piso = [int(x) for x in exactos]
    faltan = 100 - sum(piso)
    # De mayor a menor parte decimal: los que estaban mas cerca de subir.
    orden = sorted(range(len(exactos)), key=lambda i: exactos[i] - piso[i], reverse=True)
    for i in orden[:max(0, faltan)]:
        piso[i] += 1
    return piso

def _get_franja_idx(seg, franjas):
    for i, f in enumerate(franjas):
        if f['max_seg'] is None or seg < f['max_seg']:
            return i
    return len(franjas) - 1

def _calc_metricas(registros, franjas, tz_offset):
    """La cifra principal es la MEDIANA, no el promedio.

    Con una distribucion de cola larga el promedio no describe a nadie: en
    corepowerconsulting el promedio da ~3h mientras la mediana da ~17min,
    porque unos pocos casos de 38 horas arrastran a cientos de 5 minutos.
    Ningun cliente espero 3 horas. Se devuelven las tres (mediana, p90 y
    promedio) para poder mostrar el caso tipico y la cola sin que uno tape
    al otro."""
    if not registros:
        return {
            'total': 0,
            'mediana_seg': 0,
            'p90_seg': 0,
            'promedio_seg': 0,
            'maximo_seg': 0,
            'distribucion': [
                {'label': f['label'], 'tag': f['tag'], 'count': 0, 'pct': 0.0, 'color': f['color'], 'leads': []}
                for f in franjas
            ]
        }
    total = len(registros)
    segs = [r['efectivo_seg'] for r in registros]
    mediana_seg  = _pctl(segs, 50)
    p90_seg      = _pctl(segs, 90)
    promedio_seg = round(sum(segs) / total)
    maximo_seg   = max(segs)
    groups = [[] for _ in franjas]
    for r in registros:
        groups[_get_franja_idx(r['efectivo_seg'], franjas)].append(r)
    pcts = _pct_enteros([len(g) for g in groups], total)
    distribucion = []
    for i, f in enumerate(franjas):
        leads = []
        for r in sorted(groups[i], key=lambda x: x['efectivo_seg'], reverse=True)[:50]:
            local_dt = _ts_to_local(r['inicio_espera'], tz_offset)
            leads.append({
                'lead_id': r['lead_id'],
                'nombre': r.get('lead_nombre'),
                'fmt': _fmt_seg(r['efectivo_seg']),
                'fecha': _fmt_fecha_corta(local_dt),
                'asesor': asesor_de_registro(r),
                # Ver _fmt_row: abre la conversacion en la respuesta medida.
                'msg_id': r.get('respuesta_msg_id'),
                'msg_ts': r.get('respuesta_ts'),
            })
        distribucion.append({
            'label': f['label'], 'tag': f['tag'],
            'count': len(groups[i]),
            'pct': pcts[i],
            'color': f['color'],
            'leads': leads,
        })
    return {
        'total': total,
        'mediana_seg': mediana_seg,
        'p90_seg': p90_seg,
        'promedio_seg': promedio_seg,
        'maximo_seg': maximo_seg,
        'distribucion': distribucion,
    }

# Con menos respuestas que esto, el numero de un asesor es ruido: dos
# respuestas rapidas lo ponen primero por encima de alguien con cientos.
MIN_MUESTRA_ASESOR = 10

SIN_ASIGNAR = 'Sin asignar'
OTROS = 'Otros'

# Cuantas personas se dibujan por separado en la tendencia. Core Power llego a
# siete series apiladas y no se podia seguir ninguna: en barras de 20px el ojo
# no distingue siete colores. El resto va junto en "Otros", que sigue sumando
# al total.
MAX_SERIES_TENDENCIA = 5

# Respuestas minimas para pintar una celda del mapa de dia y hora.
MIN_MUESTRA_MAPA = 3

def _nombre_conversion(subdomain, fila):
    """A quien se le cuenta una conversion: el campo Asesor en las cuentas que
    lo usan (Camara China, Lizandro), si no el responsable del lead. Es el
    estado de ESE momento: si despues se reasigna, la venta no se le pasa a
    otro."""
    if campo_quien_atendio_de(subdomain) and (fila.get('asesor_nombre') or '').strip():
        return fila['asesor_nombre'].strip()
    return nombre_asesor(fila.get('responsible_user_id')) or SIN_ASIGNAR

def _convertidos(cursor, subdomain, desde_ts, hasta_ts, asesor_ids=(), asesores_nombre=(),
                 embudos_sel=(), etapas_sel=(), msj_por_venta=False):
    """Cuantos leads convirtieron entre desde_ts y hasta_ts, por asesor (16/10).

    Por ETAPA, no por campos de fecha (ver CONVERSIONES en pulse_config). Un
    lead convierte la primera vez que se lo ve PASAR a una etapa de la lista
    desde otra que no lo es. Si ya estaba en la lista cuando lo conocimos, no
    cuenta: la historia se reconstruyo desde los eventos que llegaron, y su
    primera fila es cuando lo vimos, no cuando convirtio. Sin esta regla, un
    lead ganado hace meses que recibe una edicion hoy aparecia como venta de
    hoy.

    msj_por_venta: ademas, cuantos mensajes se le mandaron a cada lead de la
    ULTIMA conversion (la venta) hasta que convirtio. Ver _mensajes_hasta.

    None si la cuenta no tiene conversiones configuradas."""
    conv = CONVERSIONES.get(subdomain) or []
    if not conv or desde_ts is None or hasta_ts is None:
        return None
    todas = sorted({e for c in conv for e in c['etapas']})
    # Solo los leads que tocaron alguna etapa de conversion en el rango, y de
    # ellos toda su historia hasta el final del rango: hace falta saber si ya
    # habian estado ahi antes.
    cursor.execute('''
        SELECT lc.lead_id, lc.desde_ts, lc.responsible_user_id, lc.asesor_nombre,
               lc.pipeline_id::text || ':' || lc.status_id::text AS etapa
          FROM leads_cambios lc
         WHERE lc.subdomain = %s AND lc.desde_ts <= %s
           AND lc.lead_id IN (SELECT DISTINCT lead_id FROM leads_cambios
                               WHERE subdomain = %s AND desde_ts BETWEEN %s AND %s
                                 AND pipeline_id::text || ':' || status_id::text = ANY(%s))
         ORDER BY lc.lead_id, lc.desde_ts''',
        (subdomain, hasta_ts, subdomain, desde_ts, hasta_ts, todas))
    historias = defaultdict(list)
    for f in _filas_en_tandas(cursor):
        historias[f['lead_id']].append(f)
    ids = set(asesor_ids or ())
    nombres = set(asesores_nombre or ())
    embs = {str(e) for e in (embudos_sel or ())}
    etas = set(etapas_sel or ())
    por_asesor = defaultdict(lambda: [0] * len(conv))
    total = [0] * len(conv)
    leads = []
    for filas in historias.values():
        for i, c in enumerate(conv):
            etapas = set(c['etapas'])
            visto, cuando = False, None
            anterior = None
            for f in filas:
                if f['etapa'] in etapas:
                    if not visto and anterior is not None and anterior not in etapas:
                        cuando = f
                    visto = True
                    if cuando:
                        break
                anterior = f['etapa']
            if not cuando or not (desde_ts <= cuando['desde_ts'] <= hasta_ts):
                continue
            nombre = _nombre_conversion(subdomain, cuando)
            if ids and cuando.get('responsible_user_id') not in ids:
                continue
            if nombres and nombre not in nombres:
                continue
            if (embs or etas) and not (cuando['etapa'].split(':')[0] in embs or cuando['etapa'] in etas):
                continue
            por_asesor[nombre][i] += 1
            total[i] += 1
            if i == len(conv) - 1:
                leads.append((cuando['lead_id'], cuando['desde_ts'], nombre))
    salida = {'nombres': [c['nombre'] for c in conv], 'por_asesor': dict(por_asesor), 'total': total}
    if msj_por_venta:
        salida['msj_por_venta'], salida['msj_por_venta_total'] = _mensajes_hasta(cursor, subdomain, leads)
    return salida

def _mensajes_hasta(cursor, subdomain, ventas):
    """Mensajes por venta (16/10, idea de Juan): de cada lead que convirtio,
    cuantos mensajes le mandamos hasta el momento de la conversion. Cuentan
    los de personas, desde Kommo o desde el celular; los del bot no.

    Las ventas sin ningun mensaje guardado no entran: son leads que se
    atendieron antes de que existiera la captura, y con 0 mensajes bajarian el
    promedio de quien los cerro.

    ventas: [(lead_id, ts, nombre)]. Devuelve ({nombre: [mensajes, ventas]},
    [mensajes, ventas] del equipo)."""
    if not ventas:
        return {}, [0, 0]
    autos = sorted(remitentes_auto_de(subdomain) - {AUTOR_DESCONOCIDO})
    cursor.execute('''
        SELECT v.lead_id, COUNT(m.msg_id) AS n
          FROM unnest(%s::text[], %s::bigint[]) AS v(lead_id, hasta)
          JOIN mensajes_asesor m ON m.subdomain = %s AND m.lead_id = v.lead_id AND m.ts <= v.hasta
         WHERE m.autor_nombre IS NULL OR NOT (m.autor_nombre = ANY(%s))
         GROUP BY v.lead_id''',
        ([str(l) for l, _, _ in ventas], [int(t) for _, t, _ in ventas], subdomain, autos))
    n_por_lead = {r['lead_id']: r['n'] for r in cursor.fetchall()}
    por_asesor = defaultdict(lambda: [0, 0])
    total = [0, 0]
    for lead_id, _, nombre in ventas:
        n = n_por_lead.get(str(lead_id), 0)
        if not n:
            continue
        por_asesor[nombre][0] += n; por_asesor[nombre][1] += 1
        total[0] += n; total[1] += 1
    return dict(por_asesor), total

def _quien_escribio(campo, uid, autor, responsible_user_id):
    """La persona a la que se le cuenta un mensaje saliente que no es del bot:
    el campo Asesor del lead si la cuenta lo usa, si no quien lo mando si
    Kommo lo identifico, si no el responsable del lead (lo que sale del
    celular no dice quien fue). La usan Mensajes enviados y Atendidos, en el
    periodo y en el dia, para que una misma persona se cuente igual."""
    campo = (campo or '').strip()
    if campo:
        return campo
    if uid:
        return nombre_de_remitente(uid, autor) or f'usuario {uid}'
    return nombre_asesor(responsible_user_id) or SIN_ASIGNAR

def _mensajes_por_asesor(cursor, subdomain, desde_ts, hasta_ts, asesor_ids=(), asesores_nombre=(),
                         embudos_sel=(), etapas_sel=()):
    """Mensajes enviados en el periodo por cada asesor, partidos en desde
    Kommo y desde el celular (16/10, pedido de Juan).

    Mismo criterio que asesor_de_registro, mensaje por mensaje: el bot va al
    bot; si no, el campo Asesor del lead en ese momento; si no, quien lo mando
    si Kommo lo identifico; si no, el responsable en ese momento.

    'Desde el celular' es todo lo que llega sin usuario de Kommo: la app de
    WhatsApp, WhatsApp Lite, Wazzup. Incluye los 'Autor desconocido' del
    registro de eventos, que en WhatsApp son casi siempre personas (Autonica:
    698 del bot contra 9.580 de personas por el mismo canal) y que la mediana
    deja afuera porque no se sabe quien fue; para contar mensajes alcanza.

    Devuelve {'por_asesor': {nombre: [kommo, celular]}, 'total': [kommo, celular],
              'atendidos': {nombre: clientes}, 'atendidos_total': clientes}."""
    if desde_ts is None or hasta_ts is None:
        return None
    cursor.execute(
        'SELECT lead_id, ts, autor_nombre, user_id FROM mensajes_asesor '
        'WHERE subdomain = %s AND ts BETWEEN %s AND %s AND lead_id IS NOT NULL',
        (subdomain, desde_ts, hasta_ts))
    # Tuplas y no dicts: en las cuentas grandes son decenas de miles de filas.
    mensajes = [(str(r['lead_id']), r['ts'], r['autor_nombre'], r['user_id'])
                for r in _filas_en_tandas(cursor)]
    leads = sorted({m[0] for m in mensajes})
    meta = {}
    if leads:
        cursor.execute(
            'SELECT lead_id, responsible_user_id, asesor_nombre, pipeline_id, status_id '
            'FROM leads_estado WHERE subdomain = %s AND lead_id = ANY(%s)', (subdomain, leads))
        meta = {str(r['lead_id']): r for r in cursor.fetchall()}
    # Atendidos deja afuera los leads borrados en Kommo, igual que el dia.
    eliminados = set()
    if leads:
        cursor.execute('SELECT lead_id FROM leads_eliminados WHERE subdomain = %s AND lead_id = ANY(%s)',
                       (subdomain, leads))
        eliminados = {str(r['lead_id']) for r in cursor.fetchall()}
    historias = _historias_de(cursor, subdomain, leads)
    claves = {l: [f['desde_ts'] for f in fs] for l, fs in historias.items()}
    autos = remitentes_auto_de(subdomain) - {AUTOR_DESCONOCIDO}
    embudos_set, etapas_set = set(embudos_sel or ()), set(etapas_sel or ())
    filtra_embudo = bool(embudos_set or etapas_set)
    ids, nombres = set(asesor_ids or ()), set(asesores_nombre or ())
    por_asesor = defaultdict(lambda: [0, 0])
    total = [0, 0]
    atendidos, atendidos_total = defaultdict(set), set()
    cfg = PULSE_CONFIG.get(subdomain, {})
    tz_offset = cfg.get('tz_offset')
    h_ini, h_fin = cfg.get('horario', (0, 24))
    por_dia = _dias_lab(cfg)
    for lead_id, ts, autor, uid in mensajes:
        estado = _estado_por_turno(historias, claves, lead_id, ts, meta.get(lead_id))
        if filtra_embudo and not _pasa_embudo(estado, embudos_set, etapas_set):
            continue
        if ids and estado.get('responsible_user_id') not in ids:
            continue
        if nombres and (estado.get('asesor_nombre') or '') not in nombres:
            continue
        es_auto = (autor or '') in autos
        if es_auto:
            nombre = nombre_de_remitente(uid, autor) or f'usuario {uid}'
        else:
            nombre = _quien_escribio(estado.get('asesor_nombre'), uid, autor, estado.get('responsible_user_id'))
        # El bot no tiene celular: sus mensajes van todos del lado de Kommo.
        k = 0 if (uid or es_auto) else 1
        por_asesor[nombre][k] += 1
        total[k] += 1
        # Atendidos (Luis, 24/11): clientes distintos a los que una persona les
        # escribio dentro del horario, haya iniciado la conversacion o
        # contestado. Misma regla de horario que "Atendidos hoy" del bloque de
        # operacion (ver _leads_trabajados_hoy), para que el dia coincida.
        if (not es_auto and autor != AUTOR_DESCONOCIDO and tz_offset is not None
                and lead_id in meta and lead_id not in eliminados):
            local = _ts_to_local(ts, tz_offset)
            h = _horas_del_dia(local.weekday(), h_ini, h_fin, por_dia) or (h_ini, h_fin)
            if h[0] <= local.hour < h[1]:
                atendidos[nombre].add(lead_id)
                atendidos_total.add(lead_id)
    return {'por_asesor': dict(por_asesor), 'total': total,
            'atendidos': {n: len(s) for n, s in atendidos.items()},
            'atendidos_total': len(atendidos_total)}

def _clientes_por_hora(cursor, subdomain, tz_offset, desde_ts, hasta_ts, asesor_ids=(),
                       sql_embudo='', params_embudo=()):
    """Cuantos clientes escriben en cada hora de la semana, promedio por dia
    (16/10, pedido de Luis para el mapa). Un cliente cuenta una vez por hora
    aunque mande varios mensajes: 5 mensajes seguidos son una sola atencion.
    Promedio y no total, para que se lea igual con 7 o con 30 dias."""
    if desde_ts is None or hasta_ts is None:
        return []
    filtro, params = '', [tz_offset * 3600, subdomain, desde_ts, hasta_ts]
    if asesor_ids or sql_embudo:
        filtro = ' AND lead_id IN (SELECT lead_id FROM leads_estado WHERE subdomain = %s'
        params.append(subdomain)
        if asesor_ids:
            filtro += ' AND responsible_user_id = ANY(%s)'
            params.append(list(asesor_ids))
        if sql_embudo:
            filtro += sql_embudo
            params.extend(params_embudo)
        filtro += ')'
    cursor.execute('''
        SELECT EXTRACT(DOW FROM t)::int AS dow, EXTRACT(HOUR FROM t)::int AS h,
               COUNT(DISTINCT (lead_id, t::date)) AS n
          FROM (SELECT lead_id, to_timestamp(ts + %s) AT TIME ZONE 'UTC' AS t
                  FROM mensajes_cliente WHERE subdomain = %s AND ts BETWEEN %s AND %s''' + filtro + ''') x
         GROUP BY 1, 2''', params)
    filas = cursor.fetchall()
    # Cuantas veces aparece cada dia de la semana en el rango, para promediar.
    veces = Counter()
    dia = _ts_to_local(desde_ts, tz_offset).date()
    fin = _ts_to_local(hasta_ts, tz_offset).date()
    while dia <= fin:
        veces[dia.weekday()] += 1
        dia += timedelta(days=1)
    salida = []
    for f in filas:
        d = (f['dow'] + 6) % 7          # Postgres: domingo = 0; aca lunes = 0
        if veces[d]:
            salida.append({'d': d, 'h': f['h'], 'prom': round(f['n'] / veces[d], 1)})
    return salida

def _atendidos_por_asesor(registros):
    """Clientes distintos que atendio cada asesor, para la tasa de conversion."""
    leads = defaultdict(set)
    for r in registros:
        leads[asesor_de_registro(r) or SIN_ASIGNAR].add(r['lead_id'])
    return {n: len(v) for n, v in leads.items()}

def _resumen_anterior(registros, rango, franjas, tz_offset):
    """Las cifras del periodo anterior para comparar (16/10). Sin los leads
    de cada franja: solo hacen falta los numeros. None si no hay periodo
    anterior medible (cae antes del corte o el rango no esta definido)."""
    if registros is None or rango is None:
        return None
    persona = [r for r in registros if not r.get('respondio_auto')]
    metricas = _calc_metricas(persona, franjas, tz_offset)
    for f in metricas['distribucion']:
        f.pop('leads', None)
    grupos = defaultdict(list)
    for r in registros:
        grupos[asesor_de_registro(r) or SIN_ASIGNAR].append(r['efectivo_seg'])
    return {
        'desde': _ts_to_local(rango[0], tz_offset).strftime('%Y-%m-%d'),
        'hasta': _ts_to_local(rango[1], tz_offset).strftime('%Y-%m-%d'),
        'metricas': metricas,
        'por_asesor': {n: {'mediana_seg': _pctl(v, 50), 'total': len(v)} for n, v in grupos.items()},
    }

def _calc_por_asesor(registros, franjas):
    """Ranking de asesores por MEDIANA, no por promedio.

    Los tiempos de respuesta tienen cola larga: una sola respuesta de 8 horas
    arruina el promedio de 40 respuestas de 3 minutos, asi que el promedio
    mide mas los casos raros que el desempeño habitual.

    Quedan fuera del ranking (se muestran igual, al final y sin puesto):
      - los que tienen menos de MIN_MUESTRA_ASESOR respuestas, porque con
        pocos casos el numero es suerte, no desempeño
      - 'Sin asignar', que no es una persona sino los leads sin responsable:
        ponerlo a competir haria que 'nadie' pueda salir primero
      - los BOTS. Se muestran a proposito, con su volumen y su tiempo, porque
        saber cuanto y que tan rapido responde el bot es informacion util. Pero
        no compiten: el Salesbot contesta en 4 segundos y encabezaria el
        ranking todos los meses, empujando a las personas hacia abajo como si
        atendieran peor que una maquina que solo saluda.
      - los CANALES: 'whatsappWZ', 'WhatsApp Business', 'WhatsApp Lite'. Son
        personas contestando desde la app o desde una integracion, o sea
        atencion real, pero Kommo no sabe QUIEN apreto enviar y registra el
        canal. En Core Power son el 54% de los mensajes. No pueden competir en
        un ranking de personas porque no son una persona."""
    # El campo custom "Asesor" manda sobre el responsable cuando esta cargado.
    # En las cuentas que comparten un usuario de Kommo entre varias personas,
    # el responsable no identifica a nadie: el trabajo de tres asesores aparece
    # bajo un solo nombre y el ranking no dice nada. Cuando el campo no viene,
    # se cae al responsable y la cuenta se comporta como siempre.
    grupos = defaultdict(list)
    bots = set()
    # Cuantas de las respuestas de cada uno salieron por un canal compartido y
    # por lo tanto se le atribuyen por ser el RESPONSABLE del lead, no porque
    # se lo haya visto contestar. No cambia el ranking, pero hay que poder
    # decirlo: no es lo mismo un numero medido que uno inferido.
    por_canal = defaultdict(int)
    for r in registros:
        nombre = asesor_de_registro(r) or SIN_ASIGNAR
        grupos[nombre].append(r['efectivo_seg'])
        if r.get('respondio_auto'):
            bots.add(nombre)
        elif not r.get('respondio_user_id') and not r.get('asesor_nombre'):
            por_canal[nombre] += 1

    # Ya no hace falta la categoria 'sin identificar': el nombre de un canal no
    # puede llegar hasta aca. asesor_de_registro solo usa el remitente cuando
    # Kommo lo identifico; si la respuesta salio por WhatsApp Lite o Wazzup, se
    # atribuye al responsable del lead, que si es una persona.
    def sin_puesto(nombre, segs):
        if nombre in bots:
            return 'automático'
        if nombre == SIN_ASIGNAR:
            return 'sin responsable'
        if len(segs) < MIN_MUESTRA_ASESOR:
            return 'pocas respuestas'
        return None

    def reparto(segs):
        """Como se repartieron las respuestas de esta persona entre las franjas.

        La mediana sola engaña: con 15 min de mediana y un p90 de 9 horas, el
        numero grande dice que todo va bien y esconde que una de cada diez
        conversaciones espero casi una jornada. El reparto muestra la cola.

        Ademas se juzga solo: "8% critico" con el total al lado avisa por si
        mismo cuando son una o dos conversaciones. Una mediana calculada sobre
        17 respuestas se ve igual de firme que una sobre 348, y no lo es.

        Van los cuatro tramos siempre, aunque alguno quede en cero: que una
        persona NO tenga criticos es justamente lo que hay que poder ver."""
        cuenta = [0] * len(franjas)
        for s in segs:
            cuenta[_get_franja_idx(s, franjas)] += 1
        # Enteros que suman 100: la tira los dibuja como anchos, asi que si no
        # sumaran 100 quedaria un hueco o se pasaria del borde.
        pcts = _pct_enteros(cuenta, len(segs))
        return [
            {'label': f['label'], 'tag': f['tag'], 'color': f['color'],
             'count': cuenta[i], 'pct': pcts[i]}
            for i, f in enumerate(franjas)
        ]

    resultado = [
        {
            'asesor': nombre,
            'total': len(segs),
            'mediana_seg': _pctl(segs, 50),
            'p90_seg': _pctl(segs, 90),
            'promedio_seg': round(sum(segs) / len(segs)),
            'distribucion': reparto(segs),
            # Cuantas se le atribuyen por ser el responsable del lead y no por
            # haberlo visto contestar: la respuesta salio por un canal
            # compartido y Kommo no dice quien la mando.
            'por_canal': por_canal.get(nombre, 0),
            'sin_puesto': sin_puesto(nombre, segs),
        }
        for nombre, segs in grupos.items()
    ]
    resultado.sort(key=lambda x: (x['sin_puesto'] is not None, x['mediana_seg']))
    return resultado

def _corte_salientes(cursor, subdomain):
    """Desde cuando esta cuenta tiene mensajes salientes propios.

    Es la frontera entre los dos metodos de medicion. Antes de esta hora la
    respuesta del asesor solo se sabe por el campo de fecha de Kommo; desde
    aca se sabe por el mensaje, con el segundo exacto y con quien lo mando.

    Se calcula por cuenta y no con una fecha fija porque cada una se suscribio
    en un momento distinto: tucoytico y corepowerconsulting el 18/08/2026, las
    otras cuatro el 24/08/2026.

    None = esa cuenta no tiene salientes y todo se mide como antes."""
    cursor.execute('SELECT MIN(ts) AS corte FROM mensajes_asesor WHERE subdomain = %s',
                   (subdomain,))
    fila = cursor.fetchone()
    return fila['corte'] if fila else None

# Turnos armados por cuenta, para no rearmarlos en cada carga. Armarlos es la
# parte cara del tablero —cargar todos los mensajes desde el corte y
# recorrerlos en Python, 1 s medido en Camara China— y NO depende de ningun
# filtro: periodo, responsable, embudo y horario se aplican despues, sobre los
# turnos ya hechos. Asi que se guardan y se reusan.
#
# La clave es el ultimo ts de cada tabla de mensajes: dos consultas de indice
# que cuestan milisegundos. Si entro un mensaje nuevo, la clave cambia y se
# rearma; si no, se reusa tal cual. No hay vencimiento por tiempo porque no
# hace falta: el dato es exacto o se rehace. Lo que cambia de filtro —el caso
# de "pongo un periodo y dice cargando"— entra de lleno.
#
# Los turnos se devuelven como estan y quien los usa no los modifica: los
# registros se construyen aparte, en _registros_de_mensajes.
#
# Incremental (19/10). En Camara China entra un mensaje por minuto, asi que la
# clave cambiaba siempre y cada tablero rearmaba el mes entero: 17 de los 29 s
# de la carga. Los turnos de un lead dependen SOLO de los mensajes de ese lead
# (ver _turnos_de_mensajes), asi que con mensajes nuevos basta recalcular los
# leads que los recibieron: el resultado es identico al rearmado completo.
#   - Se recalculan los leads con algun mensaje desde el ultimo armado menos
#     TURNOS_MARGEN_SEG: el webhook a veces entrega con atraso y un mensaje
#     puede llegar con hora anterior a otro ya guardado.
#   - Cada TURNOS_REARMADO_SEG se rearma todo igual, por si entro algo mas
#     viejo que el margen (una recuperacion de huecos, por ejemplo).
#   - Un periodo que empieza despues de lo cargado reusa lo cargado: los leads
#     de mas no tienen turnos que empiecen en ese periodo (ver desde_carga).
_turnos_cache = {}     # subdomain -> (clave, turnos, {'por_lead', 'armado'})
# Freno de memoria (27/10). Render reinicia el servicio al pasar de 512 MB (ya
# paso el 15/10) y el 27/10 estaba en 378 MB con tres cuentas grandes armadas.
# Cuando se pasa de MEMORIA_FRENO_MB, se sueltan los turnos de las cuentas que
# nadie miro hace mas de TURNOS_OCIOSO_SEG (o, si no alcanza, de todas menos la
# que se esta pidiendo) y los caches cortos. Rearmarlas despues cuesta una
# carga lenta; un reinicio, en cambio, deja a todos sin tablero.
#
# El tope sale del limite real del contenedor (05/11, Juan paso Render de
# 512 MB a 2 GB): el 80 % de lo que permite el plan. Con 420 fijo, un plan mas
# grande seguia soltando cuentas como si tuviera 512. Si no se puede leer el
# limite, 420, que es lo seguro para el plan chico.
def _limite_memoria_mb():
    for ruta in ('/sys/fs/cgroup/memory.max', '/sys/fs/cgroup/memory/memory.limit_in_bytes'):
        try:
            with open(ruta) as f:
                v = f.read().strip()
            if v.isdigit() and int(v) < 64 * 1024 ** 3:
                return int(v) // (1024 * 1024)
        except OSError:
            pass
    return None
MEMORIA_LIMITE_MB = _limite_memoria_mb()
MEMORIA_FRENO_MB = int(MEMORIA_LIMITE_MB * 0.8) if MEMORIA_LIMITE_MB else 420
TURNOS_OCIOSO_SEG = 15 * 60
_turnos_uso = {}       # subdomain -> ultima vez que se pidio (monotonic)

def _aliviar_memoria(subdomain_actual):
    mb = _memoria_mb().get('memoria_mb')
    if mb is None or mb < MEMORIA_FRENO_MB:
        return
    ahora = time.monotonic()
    otras = [s for s in list(_turnos_cache) if s != subdomain_actual]
    ociosas = [s for s in otras if ahora - _turnos_uso.get(s, 0) > TURNOS_OCIOSO_SEG]
    for s in (ociosas or otras):
        _turnos_cache.pop(s, None)
    for c in (_ahora_cache, _cmp_cache, _periodo_cache):
        c.clear()
    gc.collect()
    print(f'⚠️ freno de memoria: {mb} MB; se soltaron {ociosas or otras}, quedan {list(_turnos_cache)} '
          f'→ {_memoria_mb().get("memoria_mb")} MB')
TURNOS_MARGEN_SEG = 2 * 3600
TURNOS_REARMADO_SEG = 30 * 60

# Memoria (15/10, Render reinicio el servicio por pasarse del limite). Armar
# los turnos carga todos los mensajes de la cuenta desde el corte, y en una
# cuenta movida la clave cambia a cada rato. Dos personas abriendo el mismo
# tablero a la vez lo armaban dos veces en paralelo, y varias cuentas juntas
# sumaban los picos. Ahora: un solo armado por cuenta a la vez (el segundo
# espera y reusa el del primero) y como mucho dos armados en total.
_turnos_locks = defaultdict(threading.Lock)
_turnos_locks_guardia = threading.Lock()
_turnos_armando = threading.BoundedSemaphore(2)
FILAS_POR_TANDA = 5000

def _filas_en_tandas(cursor):
    """Las filas de la ultima consulta, de a FILAS_POR_TANDA. fetchall()
    armaba todas las filas como diccionarios a la vez antes de pasarlas a
    tuplas: el doble de memoria en el peor momento."""
    while True:
        filas = cursor.fetchmany(FILAS_POR_TANDA)
        if not filas:
            return
        yield from filas

def _turnos_cacheados(cursor, subdomain, corte, desde_carga=None):
    """desde_carga (16/10): si viene, solo se arman los turnos de los leads
    que escribieron desde ese momento, con TODA su historia. Da exactamente
    los mismos turnos para cualquier periodo que empiece en desde_carga o
    despues: un turno que empieza dentro del periodo necesita un mensaje del
    cliente dentro del periodo, y la historia de ese lead se lee entera, asi
    que el calculo de ese lead es el mismo que con todo cargado. Lo que se
    deja de leer son los leads quietos en el periodo, que en una cuenta como
    Ecoambiental (7.000 mensajes por dia) son la mayor parte."""
    cursor.execute('SELECT MAX(ts) AS m FROM mensajes_cliente WHERE subdomain = %s', (subdomain,))
    ult_cli = (cursor.fetchone() or {}).get('m')
    cursor.execute('SELECT MAX(ts) AS m FROM mensajes_asesor WHERE subdomain = %s', (subdomain,))
    ult_asr = (cursor.fetchone() or {}).get('m')
    clave = (corte, ult_cli, ult_asr, desde_carga)
    _turnos_uso[subdomain] = time.monotonic()
    v = _turnos_cache.get(subdomain)
    if _turnos_al_dia(v, corte, ult_cli, ult_asr, desde_carga):
        return v[1]
    _aliviar_memoria(subdomain)
    with _turnos_locks_guardia:
        lock = _turnos_locks[subdomain]
    with lock:
        # Quien esperaba el lock puede encontrarlo ya armado por el otro.
        v = _turnos_cache.get(subdomain)
        if _turnos_al_dia(v, corte, ult_cli, ult_asr, desde_carga):
            return v[1]
        with _turnos_armando:
            if (_turnos_sirven(v, corte, desde_carga) and v[0][1] is not None and v[0][2] is not None
                    and time.monotonic() - v[2]['armado'] < TURNOS_REARMADO_SEG):
                return _actualizar_turnos(cursor, subdomain, corte, v, ult_cli, ult_asr)
            return _armar_turnos(cursor, subdomain, corte, clave, desde_carga)

def _cubre(cargado_desde, pedido_desde):
    """Si lo cargado desde 'cargado_desde' sirve para un pedido desde
    'pedido_desde'. None es "todo"."""
    return cargado_desde is None or (pedido_desde is not None and cargado_desde <= pedido_desde)

def _turnos_sirven(v, corte, desde_carga):
    return bool(v) and len(v) > 2 and v[0][0] == corte and _cubre(v[0][3], desde_carga)

def _turnos_al_dia(v, corte, ult_cli, ult_asr, desde_carga):
    return _turnos_sirven(v, corte, desde_carga) and v[0][1] == ult_cli and v[0][2] == ult_asr

def _turnos_finales(entrantes, salientes, subdomain, corte):
    """Turnos de estos mensajes, con el mismo corte de frontera que el
    armado completo (ver _armar_turnos)."""
    if not salientes:
        return []
    turnos = _turnos_de_mensajes(entrantes, salientes, remitentes_auto_de(subdomain))
    return [t for t in turnos if t['fin'] >= corte and t['seg'] <= GAP_REACTIVACION_SEG]

def _actualizar_turnos(cursor, subdomain, corte, v, ult_cli, ult_asr):
    """Recalcula solo los leads con mensajes nuevos (ver _turnos_cache)."""
    clave_vieja, _, extra = v
    desde_carga = clave_vieja[3]
    desde = min(clave_vieja[1], clave_vieja[2]) - TURNOS_MARGEN_SEG
    cursor.execute(
        'SELECT lead_id FROM mensajes_cliente WHERE subdomain = %s AND ts >= %s '
        'UNION SELECT lead_id FROM mensajes_asesor WHERE subdomain = %s AND ts >= %s AND lead_id IS NOT NULL',
        (subdomain, desde, subdomain, desde))
    cambiados = [r['lead_id'] for r in cursor.fetchall()]
    entrantes, salientes = [], []
    if cambiados:
        cursor.execute('SELECT lead_id, ts FROM mensajes_cliente WHERE subdomain = %s AND lead_id = ANY(%s) AND ts >= %s',
                       (subdomain, cambiados, corte - GAP_REACTIVACION_SEG))
        entrantes = [(r['lead_id'], r['ts']) for r in cursor.fetchall()]
        cursor.execute('SELECT lead_id, ts, autor_nombre, user_id, msg_id FROM mensajes_asesor '
                       'WHERE subdomain = %s AND lead_id = ANY(%s) AND ts >= %s',
                       (subdomain, cambiados, corte))
        salientes = [(r['lead_id'], r['ts'], r['autor_nombre'], r['user_id'], r['msg_id']) for r in cursor.fetchall()]
        # Mismo criterio de "activo" que el armado completo: solo los leads
        # con algun mensaje del cliente desde desde_carga.
        if desde_carga is not None:
            activos = {l for l, ts in entrantes if ts >= desde_carga}
            entrantes = [e for e in entrantes if e[0] in activos]
            salientes = [m for m in salientes if m[0] in activos]
    por_lead = dict(extra['por_lead'])
    for l in cambiados:
        por_lead.pop(l, None)
    for t in _turnos_finales(entrantes, salientes, subdomain, corte):
        por_lead.setdefault(t['lead_id'], []).append(t)
    turnos = [t for ts in por_lead.values() for t in ts]
    _turnos_cache[subdomain] = ((corte, ult_cli, ult_asr, desde_carga), turnos,
                                {'por_lead': por_lead, 'armado': extra['armado']})
    return turnos

def _armar_turnos(cursor, subdomain, corte, clave, desde_carga=None):
    # Se suelta el armado anterior antes de leer: si no, durante la lectura
    # conviven el viejo y el nuevo, y la cuenta pesa el doble.
    _turnos_cache.pop(subdomain, None)

    # Los entrantes se leen desde antes del corte a proposito: un cliente pudo
    # escribir el dia anterior y recibir respuesta despues del corte. Si se
    # leyeran solo desde el corte, ese turno se mediria desde un mensaje que no
    # es el primero sin contestar.
    # Solo los leads que escribieron desde desde_carga (ver _turnos_cacheados).
    if desde_carga is not None:
        activos = (' AND lead_id IN (SELECT DISTINCT lead_id FROM mensajes_cliente '
                   'WHERE subdomain = %s AND ts >= %s)')
        p_activos = [subdomain, desde_carga]
    else:
        activos, p_activos = '', []
    cursor.execute(
        'SELECT lead_id, ts FROM mensajes_cliente WHERE subdomain = %s AND ts >= %s' + activos,
        [subdomain, corte - GAP_REACTIVACION_SEG] + p_activos)
    entrantes = [(r['lead_id'], r['ts']) for r in _filas_en_tandas(cursor)]

    cursor.execute(
        'SELECT lead_id, ts, autor_nombre, user_id, msg_id FROM mensajes_asesor '
        'WHERE subdomain = %s AND ts >= %s AND lead_id IS NOT NULL' + activos,
        [subdomain, corte] + p_activos)
    salientes = [(r['lead_id'], r['ts'], r['autor_nombre'], r['user_id'], r['msg_id'])
                 for r in _filas_en_tandas(cursor)]

    # La frontera se decide por CUANDO SE RESPONDIO, no por cuando escribio
    # el cliente. Asi cada respuesta cae en un metodo y en uno solo: la
    # consulta vieja se corta con f_ult_msj_asesor < corte. Si se partiera
    # por el inicio, una respuesta del borde quedaria contada dos veces.
    turnos = _turnos_finales(entrantes, salientes, subdomain, corte)
    por_lead = defaultdict(list)
    for t in turnos:
        por_lead[t['lead_id']].append(t)
    _turnos_cache[subdomain] = (clave, turnos, {'por_lead': dict(por_lead), 'armado': time.monotonic()})
    return turnos

def _registros_de_mensajes(cursor, subdomain, corte, tz_offset, h_ini, h_fin, dias_lab,
                           fuera_horario, desde_ts, hasta_ts, asesor_ids, asesores_nombre,
                           embudos_sel=(), etapas_sel=(), desde_carga=None):
    """Arma los registros del dashboard desde los MENSAJES, no desde los campos.

    Devuelve exactamente la misma forma que la consulta vieja, para que todo lo
    que sigue —metricas, ranking, distribucion, tendencia, extremos— no tenga
    que saber de donde salio cada fila.

    Dos diferencias de fondo con el metodo viejo:
      - mide desde el PRIMER mensaje sin contestar y cuenta TODOS los turnos.
        Los campos guardan un solo valor y cada respuesta pisa la anterior: en
        el lead 47412902 quedaba 1 respuesta donde hubo 7.
      - sabe quien contesto de verdad, incluido si fue un bot.

    Los entrantes se leen desde antes del corte a proposito: un cliente pudo
    escribir el dia anterior y recibir respuesta despues del corte. Si se
    leyeran solo desde el corte, ese turno se mediria desde un mensaje que no
    es el primero sin contestar."""
    if not corte:
        return []

    # Los turnos ya armados, o rearmados si entro un mensaje nuevo. Ver
    # _turnos_cacheados: es la parte cara y no depende de ningun filtro.
    # Desde donde cargar: el inicio del periodo, o lo que diga quien llama
    # cuando necesita dos periodos con la misma carga (el actual y el anterior).
    turnos = _turnos_cacheados(cursor, subdomain, corte,
                               desde_ts if desde_carga is None else desde_carga)
    if not turnos:
        return []

    def en_periodo(t):
        return ((desde_ts is None or t['inicio'] >= desde_ts)
                and (hasta_ts is None or t['inicio'] <= hasta_ts))

    # Solo los leads con respuestas en el periodo: con el rango por defecto son
    # una fraccion de todos, y la historia se pide por lead.
    leads = sorted({t['lead_id'] for t in turnos if en_periodo(t)})
    if not leads:
        return []

    # Nombre del lead y estado ACTUAL. El estado actual solo se usa para los
    # leads que todavia no tienen historia (ver _estado_por_turno).
    cursor.execute(
        'SELECT lead_id, responsible_user_id, lead_nombre, asesor_nombre, '
        '       pipeline_id, status_id '
        'FROM leads_estado WHERE subdomain = %s AND lead_id = ANY(%s)',
        (subdomain, leads))
    meta = {r['lead_id']: r for r in cursor.fetchall()}

    # Responsable, Asesor, embudo y etapa de CADA respuesta, en el momento en
    # que se envio. Antes salian de leads_estado, que tiene solo el valor de
    # hoy: si el lead paso del Asesor 1 al Asesor 2, las respuestas del 1
    # quedaban a nombre del 2, y el filtro por etapa solo veia la actual.
    historias = _historias_de(cursor, subdomain, leads)
    claves = {l: [f['desde_ts'] for f in fs] for l, fs in historias.items()}

    registros = []
    embudos_set, etapas_set = set(embudos_sel), set(etapas_sel)
    filtra_embudo = bool(embudos_set or etapas_set)
    for t in turnos:
        if not en_periodo(t):
            continue
        # Una respuesta de autor desconocido saca al lead de "Sin responder",
        # pero no es un tiempo de atencion medible: ni mediana ni ranking.
        if t['autor'] == AUTOR_DESCONOCIDO:
            continue
        m = meta.get(t['lead_id']) or {}
        # El momento que cuenta es el de la RESPUESTA ('fin'), no el del
        # mensaje del cliente: la atencion es de quien contesto. Si el lead se
        # reasigna mientras el cliente espera, esa espera la cierra el nuevo.
        estado = _estado_por_turno(historias, claves, str(t['lead_id']), t['fin'], m)

        # Un lead sin embudo conocido no pasa un filtro de embudo: no puede
        # colarse con los datos vacios.
        if filtra_embudo and not _pasa_embudo(estado, embudos_set, etapas_set):
            continue
        if asesor_ids and estado.get('responsible_user_id') not in asesor_ids:
            continue
        if asesores_nombre and (estado.get('asesor_nombre') or '') not in asesores_nombre:
            continue

        dt_cliente = _ts_to_local(t['inicio'], tz_offset)
        if fuera_horario:
            if _en_horario_laboral(dt_cliente, h_ini, h_fin, dias_lab):
                continue
            efectivo = t['seg']
        else:
            efectivo = _calc_tiempo_efectivo(t['inicio'], t['fin'],
                                             tz_offset, h_ini, h_fin, dias_lab)

        registros.append({
            'lead_id':             t['lead_id'],
            'lead_nombre':         (m.get('lead_nombre') or '').strip() or None,
            'inicio_espera':       t['inicio'],
            'efectivo_seg':        efectivo,
            'responsible_user_id': estado.get('responsible_user_id'),
            'asesor_nombre':       (estado.get('asesor_nombre') or '').strip() or None,
            # Quien mando el mensaje de verdad, y si fue un bot. Los lee
            # asesor_de_registro para armar el ranking.
            'respondio_nombre':    t['autor'],
            'respondio_auto':      t['auto'],
            # user_id 0 sin ser bot = contesto una PERSONA pero por fuera de
            # Kommo, desde la app o una integracion como Wazzup. Kommo no sabe
            # quien apreto enviar y registra el canal. Es atencion real, pero
            # no se puede atribuir a nadie, y el ranking tiene que decirlo.
            'respondio_user_id':   t['user_id'],
            # Con que mensaje se contesto y cuando. Es lo que deja abrir la
            # conversacion parada en esa respuesta en vez de al final.
            # Solo existe en el metodo nuevo: las filas anteriores al corte no
            # tienen mensaje propio y el link se degrada al lead.
            'respuesta_msg_id':    t.get('msg_id'),
            'respuesta_ts':        t['fin'],
        })
    return registros

def _estado_por_turno(historias, claves, lead_id, ts, actual):
    """Responsable, Asesor, embudo y etapa que valian en 'ts' para este lead.

    Con historia, el que valia en ese momento. Sin historia —un lead que no
    recibio ningun lead_update desde que existe la tabla, o antes de correr
    /backfill-cambios— el estado actual, que es exactamente lo que se usaba
    antes: en el peor caso da lo mismo que el metodo viejo, nunca algo peor."""
    h = historias.get(lead_id)
    if h:
        return _vigente_en(h, ts, claves.get(lead_id))
    return dict(actual) if actual else {}

def _pasa_embudo(estado, embudos, etapas):
    """La misma regla que _filtro_embudo, pero sobre un estado ya armado en vez
    de en SQL: el embudo de cada respuesta sale de la historia y no se puede
    filtrar en la consulta. Embudo entero O etapa suelta "pipeline:status"."""
    pid = estado.get('pipeline_id')
    if pid is None:
        return False
    return pid in embudos or f"{pid}:{estado.get('status_id')}" in etapas

# Cuantas respuestas se promedian por lead en la lista de mas lentas/rapidas.
TOP_ULTIMAS_RESPUESTAS = 5

# Cuantas hacen falta como MINIMO para que un lead entre en esa lista.
#
# Con una sola respuesta el numero es una anecdota: basta que un cliente
# escriba un viernes a la tarde para que ese lead encabece la lista de los mas
# lentos sin que eso diga nada del equipo. Con tres ya se ve un patron.
#
# El costo es que la lista se acorta, y en las cuentas con poca conversacion
# puede quedar vacia. Es preferible una lista corta y confiable a una larga
# donde los primeros puestos son casualidad.
MIN_RESPUESTAS_EXTREMOS = 3

def _fmt_row(r, tz_offset):
    local_dt = _ts_to_local(r['inicio_espera'], tz_offset)
    return {
        'lead_id': r['lead_id'],
        'nombre': r.get('lead_nombre'),
        'seg': r['efectivo_seg'],
        'fmt': _fmt_seg(r['efectivo_seg']),
        'fecha': _fmt_fecha_corta(local_dt),
        'asesor': asesor_de_registro(r),
        # Sobre cuantas respuestas se promedio: sin esto, un lead con una sola
        # respuesta y otro con cinco se leen igual.
        'respuestas': r.get('respuestas', 1),
        # Para abrir la conversacion EN la respuesta que cerro la espera, no al
        # final del chat. Van los dos: Kommo necesita el timestamp para ubicar
        # el tramo y el id para marcar el mensaje. Probado que el segundo
        # redondeado alcanza, no hacen falta los milisegundos.
        'msg_id': r.get('respuesta_msg_id'),
        'msg_ts': r.get('respuesta_ts'),
    }

def _hoy_rango_ts(tz_offset):
    hoy_local = datetime.utcnow() + timedelta(hours=tz_offset)
    inicio = _local_date_to_ts(hoy_local.strftime('%Y-%m-%d'), tz_offset)
    return inicio, inicio + 86400

def _fmt_fecha_corta(local_dt):
    """'29/07 11:24', o '20/09/25 16:24' si no es de este anio.

    Sin el anio, un lead de septiembre del anio pasado se ve identico a uno
    de este mes y no hay forma de distinguir lo urgente de lo muerto."""
    if local_dt.year == datetime.utcnow().year:
        return local_dt.strftime('%d/%m %H:%M')
    return local_dt.strftime('%d/%m/%y %H:%M')

# Nombre de respaldo para los leads que Kommo nunca bautizo. Se toma el mas
# reciente por si el contacto se renombro. Una sola definicion porque la usan
# la lista principal y las dos tarjetas del snapshot: cuando estaba solo en la
# principal, "Sin responder" seguia mostrando "Sin nombre" con el dato al lado.
SQL_NOMBRES_CLIENTE = '''
    SELECT DISTINCT ON (lead_id) lead_id, cliente_nombre
    FROM mensajes_cliente
    WHERE subdomain = %s
      AND lead_id = ANY(%s)
      AND cliente_nombre IS NOT NULL
    ORDER BY lead_id, ts DESC
'''

def _completar_nombres(subdomain, *listas, conn=None):
    """Rellena el 'nombre' vacio de varias listas de leads, en UNA consulta.

    Recibe todas las listas juntas a proposito: son dos tarjetas que se dibujan
    en la misma pantalla y pedirlas por separado seria abrir dos conexiones
    contra Supabase para lo mismo. Modifica las listas en el lugar."""
    faltan = [f['lead_id'] for lst in listas for f in lst
              if not (f.get('nombre') or '').strip()]
    if not faltan:
        return
    propia = conn is None
    if propia:
        conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        c.execute(SQL_NOMBRES_CLIENTE, (subdomain, list(set(faltan))))
        nombres = {r['lead_id']: r['cliente_nombre'] for r in c.fetchall()}
    finally:
        if propia:
            conn.close()
    for lst in listas:
        for f in lst:
            if not (f.get('nombre') or '').strip():
                f['nombre'] = nombres.get(f['lead_id'])

def _fmt_lead_estado(row, tz_offset, campo_fecha):
    local_dt = _ts_to_local(row[campo_fecha], tz_offset)
    return {
        'lead_id': row['lead_id'],
        'nombre':  row.get('lead_nombre'),
        # Mismo criterio que el ranking: si mostrara el responsable mientras el
        # ranking muestra al asesor, el mismo lead aparece con dos nombres
        # distintos en la misma pantalla.
        'asesor':  asesor_de_registro(row),
        'fecha':   _fmt_fecha_corta(local_dt),
        # Para que el tablero filtre en pantalla (02/10): el filtro de las
        # tarjetas y el de "Detalle por asesor" son independientes y se
        # aplican sobre las mismas listas, sin pedirlas dos veces.
        'responsable_id': row.get('responsible_user_id'),
        'embudo_id':      row.get('pipeline_id'),
        'etapa_id':       row.get('status_id'),
    }

# Constantes reservadas de Kommo, iguales en cualquier cuenta/pipeline:
# 142 = lead Ganado, 143 = lead Perdido. Un status_id NULL (lead sin
# eventos de status capturados aun) se trata como abierto por defecto.
STATUS_CERRADOS = (142, 143)
FILTRO_SOLO_ABIERTAS = 'AND (status_id IS NULL OR status_id NOT IN (142, 143))'
# Fuera de las listas los leads que ya no existen en Kommo (ver leads_eliminados).
FILTRO_NO_ELIMINADO = (' AND NOT EXISTS (SELECT 1 FROM leads_eliminados el '
                       'WHERE el.subdomain = le.subdomain AND el.lead_id = le.lead_id)')

# Fuera de "Sin responder" el lead cuya ULTIMA conversacion esta cerrada en
# Kommo (ver la tabla conversaciones_estado). Cerrar no es responder: el lead
# sale de la lista, pero no suma en "Atendidos hoy" ni en la mediana.
#
# La ultima es la de talk_id mas alto: Kommo abre una nueva cuando el cliente
# vuelve a escribir, asi que un lead que escribio despues del cierre vuelve
# solo a la lista. Sin conversacion conocida, el lead cuenta como antes.
#
# Con un dia pasado (hasta_ts) se mira lo que habia a esa hora: la ultima
# conversacion creada hasta ahi, y cerrada solo si el cierre fue antes. Si la
# conversacion se toco despues por otra cosa —un mensaje leido—, se la toma
# como abierta ese dia: preferible un lead de mas a uno escondido.
# Lleva cuatro parametros, todos hasta_ts.
FILTRO_CONVERSACION_ABIERTA = '''
    AND COALESCE((
        SELECT ce.abierta OR (%s IS NOT NULL AND ce.actualizada_ts > %s)
          FROM conversaciones_estado ce
         WHERE ce.subdomain = le.subdomain AND ce.lead_id = le.lead_id
           AND (%s IS NULL OR ce.creada_ts IS NULL OR ce.creada_ts <= %s)
         ORDER BY ce.talk_id DESC
         LIMIT 1
    ), TRUE)'''

def _filtro_embudo(embudos, etapas):
    """Fragmento SQL para acotar por embudo y por etapa. Se aplica sobre
    leads_estado, que es donde vive pipeline_id.

    Dos listas porque el selector es anidado: se puede tildar un embudo entero
    ('VENTAS') o solo algunas de sus etapas. Van con OR, asi que tildar el
    embudo y ademas una etapa suya no achica el resultado.

    Las etapas viajan como "pipeline:status" y no como status suelto. Kommo
    reserva 142 y 143 para ganado y perdido, asi que esos dos ids se repiten en
    TODOS los embudos con nombres distintos —en Autonica el 142 es "CITAS
    PROGRAMADAS" y en Camara China "ENTREGADO / FINALIZADO"—. Filtrar por 142 a
    secas mezclaria etapas de embudos que no tienen nada que ver."""
    if not embudos and not etapas:
        return '', []
    partes, params = [], []
    if embudos:
        partes.append('pipeline_id = ANY(%s)')
        params.append(embudos)
    if etapas:
        partes.append("(pipeline_id::text || ':' || status_id::text) = ANY(%s)")
        params.append(etapas)
    return ' AND (' + ' OR '.join(partes) + ')', params

def _embudos_con_leads(cursor, subdomain):
    """Los embudos y etapas que REALMENTE tienen leads en esta cuenta, con su
    conteo. Se lista lo que hay y no los 24 embudos que existen en Camara
    China: un selector con veinte opciones vacias no se puede usar."""
    cursor.execute(
        'SELECT pipeline_id, status_id, COUNT(*) AS leads FROM leads_estado '
        'WHERE subdomain = %s AND pipeline_id IS NOT NULL '
        'GROUP BY pipeline_id, status_id', (subdomain,))
    por_embudo = defaultdict(lambda: {'leads': 0, 'etapas': []})
    for r in cursor.fetchall():
        e = por_embudo[r['pipeline_id']]
        e['leads'] += r['leads']
        if r['status_id'] is not None:
            e['etapas'].append({
                'id':     r['status_id'],
                'clave':  f"{r['pipeline_id']}:{r['status_id']}",
                'nombre': nombre_etapa(subdomain, r['pipeline_id'], r['status_id']),
                'leads':  r['leads'],
            })
    salida = [
        {
            'id':     pid,
            'nombre': nombre_embudo(subdomain, pid),
            'leads':  v['leads'],
            'etapas': sorted(v['etapas'], key=lambda x: -x['leads']),
        }
        for pid, v in por_embudo.items()
    ]
    salida.sort(key=lambda x: -x['leads'])
    return salida

# Un dia con menos de esta fraccion del volumen habitual de la cuenta no se
# capturo entero. 0.30 y no 0: el apagon del 31/08 dejo unos minutos de datos
# en cada punta, asi que mirar "dias con CERO eventos" no lo detecta —que es
# justamente lo que pasaba con el piso de captura, que trabaja por dia—.
FRACCION_DIA_COMPLETO = 0.30

def _dias_parciales(subdomain, conn=None):
    """Dias en los que capturamos MUY por debajo de lo habitual.

    Un numero historico calculado sobre un dia asi miente: parece que nadie
    contesto cuando lo que pasa es que no estabamos escuchando. Se compara
    contra la mediana de mensajes por dia de la propia cuenta, no contra un
    umbral fijo, porque el volumen va de 600 mensajes diarios en Camara China
    a 20 en Core Power.

    Se mide sobre mensajes_asesor, que es chica y esta indexada por
    (subdomain, ts); recorrer 'eventos' costaria un segundo."""
    propia = conn is None
    if propia:
        conn = get_conn()
    try:
        c = conn.cursor()
        c.execute(
            "SELECT TO_CHAR(TO_TIMESTAMP(ts), 'YYYY-MM-DD'), COUNT(*) "
            'FROM mensajes_asesor WHERE subdomain = %s GROUP BY 1',
            (subdomain,))
        por_dia = dict(c.fetchall())
    finally:
        if propia:
            conn.close()
    if len(por_dia) < 3:
        return set()
    cuentas = sorted(por_dia.values())
    mediana = cuentas[len(cuentas) // 2]
    piso = mediana * FRACCION_DIA_COMPLETO
    return {dia for dia, n in por_dia.items() if n < piso}

_DIAS_PARCIALES_TTL_SEG = 3600
_dias_parciales_cache = {}

def dias_parciales(subdomain, conn=None):
    """_dias_parciales con cache de una hora: cambia una vez por dia."""
    ahora = time.monotonic()
    v = _dias_parciales_cache.get(subdomain)
    if v and v[1] > ahora:
        return v[0]
    valor = _dias_parciales(subdomain, conn)
    _dias_parciales_cache[subdomain] = (valor, ahora + _DIAS_PARCIALES_TTL_SEG)
    return valor

def _leads_estado_en(subdomain, ts, subconjunto_sql, subconjunto_params):
    """FROM de leads_estado con responsable, asesor, embudo y etapa como
    eran en 'ts', sacados de la historia (leads_cambios).

    Se usa como 'leads_estado le' en las listas de un dia PASADO, con las
    mismas columnas, asi los filtros de responsable, embudo y ganados/perdidos
    funcionan igual que con el estado de hoy.

    La fila elegida es la ultima que empezo antes o en 'ts'; si todas son
    posteriores, la primera. Es la regla de _vigente_en. Sin historia se usa
    el estado actual, como antes.

    'subconjunto_sql' acota los leads (los que tuvieron mensajes ese dia):
    sin eso la busqueda en la historia se haria para todos los leads de la
    cuenta, 50.000 en Camara China, en cada refresco del comparativo."""
    sql = f'''(SELECT e.subdomain, e.lead_id, e.lead_nombre,
                      COALESCE(h.responsible_user_id, e.responsible_user_id) AS responsible_user_id,
                      COALESCE(h.asesor_nombre,       e.asesor_nombre)       AS asesor_nombre,
                      COALESCE(h.pipeline_id,         e.pipeline_id)         AS pipeline_id,
                      COALESCE(h.status_id,           e.status_id)           AS status_id
                 FROM leads_estado e
            LEFT JOIN LATERAL (
                   SELECT lc.responsible_user_id, lc.asesor_nombre, lc.pipeline_id, lc.status_id
                     FROM leads_cambios lc
                    WHERE lc.subdomain = e.subdomain AND lc.lead_id = e.lead_id
                    ORDER BY (lc.desde_ts <= %s) DESC,
                             CASE WHEN lc.desde_ts <= %s THEN -lc.desde_ts ELSE lc.desde_ts END
                    LIMIT 1) h ON TRUE
                WHERE e.subdomain = %s AND e.lead_id IN ({subconjunto_sql}))'''
    return sql, [ts, ts, subdomain] + list(subconjunto_params)

# Dias de calendario desde el ultimo mensaje del cliente a partir de los cuales
# un lead "sin responder" deja de mostrarse como pendiente del dia y pasa a un
# grupo aparte (Luis, 01/10/2026). Con la lista mezclada, un cliente que
# escribio hace tres semanas se leia como algo de hoy, y la lista de criticos
# se llenaba de casos que ya nadie va a atender —o que si se respondieron por
# un canal que no capturamos—. Dias de CALENDARIO y no horas laborales: "hace
# 3 semanas" tiene que leerse como 3 semanas. Lo decide el cliente.
DIAS_SIN_RESPONDER_RECIENTE = 7

def _separar_antiguos(leads):
    """(recientes, antiguos) segun la marca 'antiguo' de cada lead."""
    return ([l for l in leads if not l.get('antiguo')],
            [l for l in leads if l.get('antiguo')])

def _leads_no_respondidos(subdomain, tz_offset, responsible_user_ids=None,
                          solo_abiertas=False, desde_ts=None,
                          sql_embudo='', params_embudo=(), corte=None, conn=None,
                          hasta_ts=None, incluir_conv_cerradas=False):
    """Leads cuyo último mensaje es del cliente: nadie contestó después.

    Se calcula con los MENSAJES y desde el corte, no con los campos de fecha
    de Kommo. Los campos tenían tres problemas, y los tres inflaban el número:

      - 'f_ult_msj_asesor IS NULL' no quiere decir que nadie contestó, quiere
        decir que el campo está vacío. De ahí salían los 1.556 falsos
        positivos de Cámara China.
      - vienen redondeados al minuto: cliente 10:30:50 y asesor 10:30:20 dan
        los dos '10:30' y la comparación falla.
      - se desactualizan. En el lead 23798351 el campo decía 11:20 y los
        mensajes reales del asesor eran de 16:52, 17:04 y 17:08.

    El precio es que el número solo cubre desde el corte: antes de esa fecha
    Kommo no nos mandaba los salientes y no hay con qué reemplazar el campo.
    Se prefiere un número más chico y cierto a uno grande que nadie puede
    usar; la fecha se muestra en la tarjeta.

    Cuenta como respuesta CUALQUIER saliente, incluido el del bot: la tarjeta
    dice "sin responder", y el bot respondió. Que ese saludo no sea atención
    de verdad es otra pregunta, y se mide aparte.

    Sin corte —cuenta sin salientes capturados— se cae al método viejo."""
    propia = conn is None
    if propia:
        conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        if corte:
            # Un momento PASADO usa el responsable, asesor, embudo y etapa de
            # ese momento (revision del 26/09). Con el estado de hoy, un lead
            # abierto ayer y ganado hoy desaparecia de la lista de ayer.
            if hasta_ts is not None:
                tabla_le, params_le = _leads_estado_en(
                    subdomain, hasta_ts,
                    'SELECT lead_id FROM mensajes_cliente '
                    'WHERE subdomain = %s AND ts >= %s AND ts <= %s',
                    [subdomain, corte, hasta_ts])
            else:
                tabla_le, params_le = 'leads_estado', []
            # La espera se cuenta desde el ULTIMO mensaje del cliente (Juan,
            # 01/10): si escribio hace 48 h, nadie contesto, y volvio a escribir
            # hace 5 h, el lead figura con 5 h. Del tramo sin respuesta se
            # devuelve tambien el PRIMER mensaje —cuando empezo, cuantos van y
            # su id—: el clic abre la conversacion ahi para leer todo lo
            # pendiente en orden, y el tablero lo muestra como contexto.
            # (Del 26/09 al 01/10 se conto desde el primero.)
            query = f'''
                SELECT le.lead_id, le.responsible_user_id, le.lead_nombre,
                       le.asesor_nombre, le.pipeline_id, le.status_id,
                       cli.ultimo AS f_ult_msj_cliente,
                       pen.primero AS inicio_espera, pen.pendientes,
                       (SELECT mc2.msg_id FROM mensajes_cliente mc2
                         WHERE mc2.subdomain = le.subdomain AND mc2.lead_id = le.lead_id
                           AND mc2.ts = pen.primero AND mc2.msg_id IS NOT NULL
                         LIMIT 1) AS primer_msg_id
                  FROM {tabla_le} le
                  JOIN (SELECT lead_id, MAX(ts) AS ultimo FROM mensajes_cliente
                         WHERE subdomain = %s AND ts >= %s AND (%s IS NULL OR ts <= %s)
                         GROUP BY lead_id) cli
                    ON cli.lead_id = le.lead_id
             LEFT JOIN (SELECT lead_id, MAX(ts) AS ultimo FROM mensajes_asesor
                         WHERE subdomain = %s AND lead_id IS NOT NULL
                           AND (%s IS NULL OR ts <= %s)
                         GROUP BY lead_id) asr
                    ON asr.lead_id = le.lead_id
             LEFT JOIN LATERAL (
                   SELECT MIN(mc.ts) AS primero, COUNT(*) AS pendientes
                     FROM mensajes_cliente mc
                    WHERE mc.subdomain = le.subdomain AND mc.lead_id = le.lead_id
                      AND mc.ts >= %s AND mc.ts > COALESCE(asr.ultimo, 0)
                      AND (%s IS NULL OR mc.ts <= %s)) pen ON TRUE
                 WHERE le.subdomain = %s
                   AND (asr.ultimo IS NULL OR cli.ultimo > asr.ultimo)
            '''
            # hasta_ts reconstruye el estado en un momento PASADO: quienes
            # estaban esperando a esa hora. No hace falta guardar ninguna foto
            # —tenemos cada mensaje con su timestamp de los dos lados—, alcanza
            # con no mirar lo que llego despues. Con hasta_ts=None es el ahora.
            params = (params_le +
                      [subdomain, corte, hasta_ts, hasta_ts,
                       subdomain, hasta_ts, hasta_ts,
                       corte, hasta_ts, hasta_ts,
                       subdomain])
        else:
            query = '''
                SELECT lead_id, responsible_user_id, f_ult_msj_cliente,
                       f_ult_msj_cliente AS inicio_espera, lead_nombre, asesor_nombre,
                       pipeline_id, status_id
                FROM leads_estado le
                WHERE subdomain = %s
                  AND f_ult_msj_cliente IS NOT NULL
                  AND (f_ult_msj_asesor IS NULL OR f_ult_msj_cliente > f_ult_msj_asesor)
            '''
            params = [subdomain]
            if desde_ts is not None:
                query += ' AND f_ult_msj_cliente >= %s'
                params.append(desde_ts)
        # La casilla "Incluir conversaciones cerradas" (15/09): sin marcar,
        # solo los leads con la conversacion abierta en Kommo.
        query += FILTRO_NO_ELIMINADO
        if not incluir_conv_cerradas:
            query += FILTRO_CONVERSACION_ABIERTA
            params.extend([hasta_ts] * 4)
        if responsible_user_ids:
            query += ' AND responsible_user_id = ANY(%s)'
            params.append(list(responsible_user_ids))
        if solo_abiertas:
            query += ' ' + FILTRO_SOLO_ABIERTAS
        if sql_embudo:
            query += sql_embudo
            params.extend(params_embudo)
        query += ' ORDER BY f_ult_msj_cliente DESC'
        c.execute(query, params)
        rows = c.fetchall()
    finally:
        if propia:
            conn.close()

    # Cuanto lleva esperando cada uno, en segundos EFECTIVOS (horario laboral
    # de la cuenta), para que el tablero le ponga la misma franja que usa el
    # analisis del periodo. Pedido en la reunion del 31/08: la lista tenia 229
    # leads ordenados por fecha y no habia forma de saber a cual atender
    # primero. Con la espera se ordena y se pinta; sin ella es una lista.
    #
    # Efectivo y no real a proposito: un cliente que escribio a las 19:00 y
    # son las 8:05 lleva 13 horas reales pero 5 minutos laborales, y la franja
    # "Critico" sobre las 13 horas diria que el equipo fallo cuando estaba
    # cerrado. Es el mismo criterio del numero grande.
    cfg = PULSE_CONFIG.get(subdomain, {})
    h_ini, h_fin = cfg.get('horario', (0, 24))
    dias_lab = _dias_lab(cfg)
    # El reloj es el momento que se esta mirando: ahora, o el corte del dia
    # pasado. Con time.time() siempre, un mismo dia pasado sumaba espera cada
    # vez que se lo consultaba (revision del 26/09).
    reloj = int(hasta_ts) if hasta_ts else int(time.time())
    salida = []
    for r in rows:
        ultimo = r['f_ult_msj_cliente']
        primero = r.get('inicio_espera') or ultimo
        # Fecha y espera del ULTIMO mensaje: es lo que ordena la lista y le
        # pone la franja. Lo del primero va aparte, como contexto.
        fila = _fmt_lead_estado(r, tz_offset, 'f_ult_msj_cliente')
        fila['espera_seg'] = _calc_tiempo_efectivo(
            ultimo, reloj, tz_offset, h_ini, h_fin, dias_lab)
        fila['pendientes'] = int(r.get('pendientes') or 1)
        # Antiguedad en dias de calendario, contra el mismo reloj de la espera:
        # en un dia pasado se mide contra ese dia, no contra hoy.
        fila['dias_desde_ultimo'] = max(0, (reloj - int(ultimo)) // 86400)
        fila['antiguo'] = fila['dias_desde_ultimo'] >= DIAS_SIN_RESPONDER_RECIENTE
        fila['primer_fecha'] = _fmt_fecha_corta(_ts_to_local(primero, tz_offset))
        fila['primer_espera_seg'] = _calc_tiempo_efectivo(
            primero, reloj, tz_offset, h_ini, h_fin, dias_lab)
        # El enlace del tablero usa msg_id y msg_ts para abrir el chat en ese
        # mensaje (ver leadHref). Sin id guardado, cae al lead como antes.
        if r.get('primer_msg_id'):
            fila['msg_id'] = r['primer_msg_id']
            fila['msg_ts'] = primero
        salida.append(fila)
    return salida

def _dia_valido(subdomain, tz_offset, fecha, corte, conn):
    """(inicio, fin_del_dia) de esa fecha, o None si no se puede reconstruir.

    Se niega cuando el numero no seria honesto:
      - antes del corte no teniamos los salientes, asi que todo pareceria sin
        responder;
      - un dia con captura parcial —el apagon del 31/08— da lo mismo;
      - una fecha futura no existe.
    Es preferible no mostrar un numero a mostrar uno que miente."""
    if not fecha or not corte:
        return None
    try:
        inicio = _local_date_to_ts(fecha, tz_offset)
    except (ValueError, TypeError):
        return None
    # HOY no cuenta como dia reconstruible: todavia no termino. Para el ahora
    # esta el camino en vivo, y como referencia del comparativo seria injusto
    # —medio dia contra un dia entero—.
    hoy_inicio, _ = _hoy_rango_ts(tz_offset)
    if inicio < corte or inicio >= hoy_inicio:
        return None
    if fecha in dias_parciales(subdomain, conn):
        return None
    return inicio, inicio + 86400

def estado_de_dia(subdomain, tz_offset, h_ini, h_fin, fecha, corte, conn,
                  asesor_ids=None, solo_abiertas=False,
                  sql_embudo='', params_embudo=(), hasta_ts=None,
                  incluir_conv_cerradas=False):
    """El estado del snapshot en un dia PASADO: las mismas dos listas.

    No hace falta ninguna foto guardada: tenemos cada mensaje entrante y
    saliente con su timestamp, asi que el estado de cualquier momento se
    reconstruye mirando solo lo que habia llegado hasta entonces. Esto se
    creyo imposible por un rato y no lo es.

    'hasta_ts' corta el dia a una hora. Se usa cuando el otro lado de la
    comparacion es HOY, que va por la mitad: comparar medio dia contra un dia
    entero infla la diferencia. Entre dos dias pasados no se corta nada,
    porque los dos terminaron.

    Devuelve las listas completas y no solo los conteos: son las mismas que
    dibujan los paneles, asi que elegir una fecha cambia todo el bloque sin
    codigo nuevo."""
    rango = _dia_valido(subdomain, tz_offset, fecha, corte, conn)
    if rango is None:
        return None
    inicio, fin = rango
    tope = min(hasta_ts, fin) if hasta_ts else fin

    sin_responder = _leads_no_respondidos(
        subdomain, tz_offset, asesor_ids, solo_abiertas, corte,
        sql_embudo, params_embudo, corte, conn=conn, hasta_ts=tope,
        incluir_conv_cerradas=incluir_conv_cerradas)
    trabajados, solo_bot = _leads_trabajados_hoy(
        subdomain, tz_offset, h_ini, h_fin, asesor_ids, solo_abiertas,
        sql_embudo, params_embudo, corte, conn=conn, rango=(inicio, tope))
    _completar_nombres(subdomain, sin_responder, trabajados, solo_bot, conn=conn)
    return {
        'fecha':              fecha,
        'no_respondidos':     sin_responder,
        'trabajados_hoy':     trabajados,
        'atendidos_solo_bot': solo_bot,
    }

def _hora_del_dia(tz_offset):
    """Cuantos segundos lleva el dia de hoy, en la zona de la cuenta."""
    hoy_inicio, _ = _hoy_rango_ts(tz_offset)
    return int(time.time()) - hoy_inicio

def _ayer_de(tz_offset, fecha=None):
    """El dia anterior a 'fecha', o a hoy si no se pasa ninguna."""
    if fecha:
        try:
            base = datetime.strptime(fecha, '%Y-%m-%d')
        except (ValueError, TypeError):
            base = datetime.utcnow() + timedelta(hours=tz_offset)
    else:
        base = datetime.utcnow() + timedelta(hours=tz_offset)
    return (base - timedelta(days=1)).strftime('%Y-%m-%d')

def _ids_de(param):
    """Enteros de un parametro repetido y/o separado por comas."""
    fuera = []
    for crudo in request.args.getlist(param):
        for p in str(crudo).split(','):
            p = p.strip()
            if p.lstrip('-').isdigit():
                fuera.append(int(p))
    return sorted(set(fuera))

def _nombres_de(param):
    """Nombres de un parametro repetido. Separador '||' y no coma: hay
    apellidos compuestos y nombres de canal con coma."""
    return sorted({p.strip() for crudo in request.args.getlist(param)
                   for p in str(crudo).split('||') if p.strip()})

def _solo_estos_asesores(listas, nombres):
    """Deja en cada lista solo los leads de esos asesores.

    Se filtra por el nombre YA RESUELTO —el que muestra la tabla, con toda la
    cadena de atribucion aplicada— y no por una columna de la base: quien
    elige un nombre del selector lo eligio porque lo vio en la tabla, y tiene
    que quedarse con esas mismas filas."""
    sel = set(nombres)
    return [[l for l in lst if (l.get('asesor') or SIN_ASIGNAR) in sel] for lst in listas]

# Caches cortos del bloque de operacion (19/10). Cambiar solo "Comparar con"
# recalculaba tambien el ahora entero: en Camara China, 1,5 s de los 2,5 de
# cada cambio, y mas cuando el servidor esta ocupado. El ahora se reusa 30 s
# —el refresco automatico es cada 90, asi que sigue al dia—; un comparativo se
# reusa mientras no cambie el corte "a esta hora", en tramos de 2 minutos.
AHORA_CACHE_SEG = 30
_ahora_cache = {}
PERIODO_CACHE_SEG = 180
_periodo_cache = {}
_cmp_cache = {}

def _congelar(x):
    """Una version inmutable de x para usar en una clave de cache (27/10).
    Los parametros del filtro de embudo traen listas —[[8969355]]—, y una
    tupla con una lista adentro no sirve de clave: con un embudo elegido, el
    tablero se caia con 'unhashable type: list'."""
    if isinstance(x, (list, tuple, set, frozenset)):
        return tuple(_congelar(v) for v in x)
    if isinstance(x, dict):
        return tuple(sorted((k, _congelar(v)) for k, v in x.items()))
    return x

# Entradas como mucho por cache (27/10). Antes se vaciaba recien a las 300, y
# cada entrada del ahora son las listas enteras de una cuenta: con muchas
# combinaciones de filtros, cientos de MB en memoria sin que nadie las use.
CACHE_MAX_ENTRADAS = 40

def _con_cache(cache, clave, vigencia, calcular):
    ahora = time.monotonic()
    v = cache.get(clave)
    if v and ahora - v[0] < vigencia:
        return copy.deepcopy(v[1])
    r = calcular()
    # Fuera lo vencido; y si aun sobran, las mas viejas.
    for k in [k for k, (t, _) in list(cache.items()) if ahora - t >= vigencia]:
        cache.pop(k, None)
    while len(cache) >= CACHE_MAX_ENTRADAS:
        cache.pop(min(cache, key=lambda k: cache[k][0]), None)
    cache[clave] = (ahora, copy.deepcopy(r))
    return r

def _bloque_ahora(subdomain, tz_offset, h_ini, h_fin, corte, piso, conn,
                  asesor_ids=None, solo_abiertas=False, sql_embudo='', params_embudo=(),
                  incluir_conv_cerradas=False):
    """Todo el bloque de operacion: las dos listas y su comparativo.

    Por defecto es el AHORA. Con ?dia=YYYY-MM-DD pasa a ser el estado de ese
    dia —los dos numeros, las listas y la tabla por asesor, todo—, porque son
    las mismas listas. Con ?comparar=YYYY-MM-DD se elige contra que dia se
    compara; por defecto, el dia anterior al que se este mirando.

    El corte por hora solo aplica cuando la base es hoy: hoy va por la mitad
    y compararlo contra un dia entero infla la diferencia. Entre dos dias
    pasados se toman enteros los dos.

    FILTROS PROPIOS: el bloque tiene dos, independientes entre si y de los
    del periodo (reuniones del 31/08 y Juan, 02/10): el de las tarjetas,
    arriba, y el de "Detalle por asesor". Los dos filtran las MISMAS listas,
    asi que las listas viajan enteras —cada lead con su responsable_id y
    embudo_id— y cada filtro se aplica en pantalla. Pedirlas una vez por
    filtro duplicaria la consulta mas cara del tablero.

    Lo unico que no se puede filtrar en pantalla es el comparativo, que es
    un conteo de otro dia: ese se arma aca con el filtro de las tarjetas
    (tj_asesor, tj_asesorcampo, tj_embudo, tj_etapa), que es al que
    acompaña. Embudo y etapa van con OR, como en el filtro del periodo."""
    tj_asesores  = _ids_de('tj_asesor')
    tj_nombres   = _nombres_de('tj_asesorcampo')
    tj_embudos   = _ids_de('tj_embudo')
    # "pipeline:status", igual que 'etapa' en el periodo (ver _filtro_embudo).
    tj_etapas    = sorted({p.strip() for crudo in request.args.getlist('tj_etapa')
                           for p in str(crudo).split(',') if ':' in p})
    sql_embudo, params_embudo = '', ()
    asesor_ids = None

    dia = (request.args.get('dia') or '').strip()
    base_es_hoy = True
    if dia:
        est = estado_de_dia(subdomain, tz_offset, h_ini, h_fin, dia, corte, conn,
                            asesor_ids, solo_abiertas, sql_embudo, params_embudo,
                            incluir_conv_cerradas=incluir_conv_cerradas)
        if est is not None:
            base_es_hoy = False
            no_respondidos = est['no_respondidos']
            trabajados     = est['trabajados_hoy']
            solo_bot       = est['atendidos_solo_bot']
    if base_es_hoy:
        # La fecha pedida no sirve (antes del corte, dia parcial, futura): se
        # cae al ahora y se dice cual se uso, para que la pantalla no muestre
        # una fecha elegida y numeros de otra.
        dia = None
        def _ahora():
            nr = _leads_no_respondidos(subdomain, tz_offset, asesor_ids, solo_abiertas,
                                       piso, sql_embudo, params_embudo, corte, conn=conn,
                                       incluir_conv_cerradas=incluir_conv_cerradas)
            tr, sb = _leads_trabajados_hoy(subdomain, tz_offset, h_ini, h_fin,
                                           asesor_ids, solo_abiertas,
                                           sql_embudo, params_embudo, corte, conn=conn)
            _completar_nombres(subdomain, nr, tr, sb, conn=conn)
            return nr, tr, sb
        clave_ahora = (subdomain, tuple(sorted(asesor_ids or ())), solo_abiertas, sql_embudo,
                       _congelar(params_embudo), piso, corte, incluir_conv_cerradas)
        no_respondidos, trabajados, solo_bot = _con_cache(_ahora_cache, clave_ahora, AHORA_CACHE_SEG, _ahora)

    # Lo de mas de DIAS_SIN_RESPONDER_RECIENTE dias va aparte: el numero de la
    # tarjeta, los criticos y la tabla por asesor cuentan solo lo reciente.
    no_respondidos, antiguos = _separar_antiguos(no_respondidos)

    contra = (request.args.get('comparar') or '').strip() or _ayer_de(tz_offset, dia)
    tj_sql_embudo, tj_params_embudo = _filtro_embudo(tj_embudos, tj_etapas)
    clave_cmp = (subdomain, contra, tuple(sorted(tj_asesores or ())), solo_abiertas, tj_sql_embudo,
                 _congelar(tj_params_embudo), base_es_hoy, tuple(sorted(tj_nombres or ())),
                 incluir_conv_cerradas, corte, int(time.time() // 120) if base_es_hoy else 0)
    comparado = _con_cache(_cmp_cache, clave_cmp, 600, lambda: comparar_snapshot(
        subdomain, tz_offset, h_ini, h_fin, contra,
        corte, conn, tj_asesores or None, solo_abiertas,
        tj_sql_embudo, tj_params_embudo, base_es_hoy=base_es_hoy,
        nombres=tj_nombres,
        incluir_conv_cerradas=incluir_conv_cerradas))
    return {
        'no_respondidos':     no_respondidos,
        'no_respondidos_antiguos': antiguos,
        'dias_reciente':      DIAS_SIN_RESPONDER_RECIENTE,
        'trabajados_hoy':     trabajados,
        'atendidos_solo_bot': solo_bot,
        'comparado':          comparado,
        # Que dia se esta mirando de verdad. None = hoy, en vivo.
        'dia': dia,
    }

def comparar_snapshot(subdomain, tz_offset, h_ini, h_fin, fecha, corte, conn,
                      asesor_ids=None, solo_abiertas=False,
                      sql_embudo='', params_embudo=(), base_es_hoy=True, nombres=(),
                      incluir_conv_cerradas=False):
    """Los dos numeros del snapshot en un dia pasado, para el comparativo.

    Con base_es_hoy se corta a la MISMA hora que lleva hoy; entre dos dias
    pasados se toman los dias enteros. Ver estado_de_dia.

    'nombres' acota a esos asesores, con el mismo criterio que el bloque: sin
    esto, con un filtro puesto se compararia una parte contra el total."""
    inicio = _dia_valido(subdomain, tz_offset, fecha, corte, conn)
    if inicio is None:
        return None
    hasta = inicio[0] + _hora_del_dia(tz_offset) if base_es_hoy else None
    est = estado_de_dia(subdomain, tz_offset, h_ini, h_fin, fecha, corte, conn,
                        asesor_ids, solo_abiertas, sql_embudo, params_embudo,
                        hasta_ts=hasta, incluir_conv_cerradas=incluir_conv_cerradas)
    if est is None:
        return None
    if nombres:
        est['no_respondidos'], est['trabajados_hoy'], est['atendidos_solo_bot'] = \
            _solo_estos_asesores([est['no_respondidos'], est['trabajados_hoy'],
                                  est['atendidos_solo_bot']], nombres)
    return {
        'fecha':          fecha,
        # Solo lo reciente, igual que la tarjeta: comparar contra un numero que
        # incluye lo viejo inflaria la diferencia.
        'no_respondidos': len(_separar_antiguos(est['no_respondidos'])[0]),
        'trabajados_hoy': len(est['trabajados_hoy']) + len(est['atendidos_solo_bot']),
        # Para la columna "vs el otro dia" de Detalle por asesor (16/10): cuantos
        # atendio cada uno ese dia, con el mismo nombre que muestra la tabla.
        # Cada lead cuenta para cada persona que le escribio (26/11), igual
        # que la tabla de hoy; sin esa lista, para su asesor como antes.
        'atendidos_por_asesor': dict(Counter(n for l in est['trabajados_hoy']
                                             for n in (l.get('asesores') or [l.get('asesor') or SIN_ASIGNAR]))),
        'atendidos_solo_bot': len(est['atendidos_solo_bot']),
    }

def _leads_trabajados_hoy(subdomain, tz_offset, h_ini, h_fin, responsible_user_ids=None,
                          solo_abiertas=False, sql_embudo='', params_embudo=(),
                          corte=None, conn=None, rango=None):
    """Leads que recibieron respuesta hoy, SEPARADOS en dos listas: los que
    atendio una persona y los que solo contesto el bot.

    Devuelve (por_persona, solo_bot).

    Por que separarlos: el bot saluda a todos los leads nuevos, y ese saludo
    deja el ultimo mensaje del lado nuestro. O sea que el lead deja de figurar
    en "Sin responder" y pasa a figurar en "Atendidos hoy" sin que ninguna
    persona lo haya mirado. Es el punto ciego del tablero: los que PARECEN
    atendidos y no lo estan.

    Se calcula desde 'mensajes_asesor' y no desde el campo f_ult_msj_asesor,
    que es lo que se hacia antes. El campo no dice quien escribio: se actualiza
    igual si contesto el bot, asi que mezclaba los dos en un solo numero.

    Sin 'corte' (cuenta sin salientes capturados) se cae al metodo viejo y todo
    queda en la lista de personas, que es como se comportaba hasta ahora."""
    # 'rango' permite pedir otro dia —el comparativo contra ayer— con la misma
    # consulta: son mensajes con timestamp, no una foto guardada.
    inicio, fin = rango if rango else _hoy_rango_ts(tz_offset)
    autos = list(remitentes_auto_de(subdomain))
    propia = conn is None
    if propia:
        conn = get_conn()
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        if corte:
            # Un dia pasado con el estado del lead al final de ese dia, igual
            # que Sin responder (ver _leads_estado_en).
            if rango:
                tabla_le, params_le = _leads_estado_en(
                    subdomain, fin,
                    'SELECT lead_id FROM mensajes_asesor WHERE subdomain = %s '
                    'AND ts >= %s AND ts < %s AND lead_id IS NOT NULL',
                    [subdomain, inicio, fin])
            else:
                tabla_le, params_le = 'leads_estado', []
            # ultimo_de_persona es NULL cuando lo unico que llego hoy fue del
            # bot: eso es exactamente lo que separa las dos listas.
            query = f'''
                SELECT le.lead_id, le.responsible_user_id, le.lead_nombre, le.asesor_nombre,
                       MAX(ma.ts) AS f_ult_msj_asesor,
                       MAX(ma.ts) FILTER (
                           WHERE NOT (COALESCE(ma.autor_nombre, '') = ANY(%s))
                       ) AS ultimo_de_persona,
                       le.pipeline_id, le.status_id
                  FROM mensajes_asesor ma
                  JOIN {tabla_le} le
                    ON le.subdomain = ma.subdomain AND le.lead_id = ma.lead_id
                 WHERE ma.subdomain = %s AND ma.ts >= %s AND ma.ts < %s
            '''
            params = [autos] + params_le + [subdomain, inicio, fin]
        else:
            query = '''
                SELECT lead_id, responsible_user_id, lead_nombre, asesor_nombre,
                       f_ult_msj_asesor, f_ult_msj_asesor AS ultimo_de_persona,
                       pipeline_id, status_id
                  FROM leads_estado
                 WHERE subdomain = %s
                   AND f_ult_msj_asesor >= %s AND f_ult_msj_asesor < %s
            '''
            params = [subdomain, inicio, fin]

        if corte:
            query += FILTRO_NO_ELIMINADO
        if responsible_user_ids:
            query += ' AND responsible_user_id = ANY(%s)'
            params.append(list(responsible_user_ids))
        # Ganados y perdidos SI cuentan como atendidos (Juan, 26/11): si el
        # asesor le escribio hoy, lo atendio, aunque despues cerrara la venta.
        # 'solo_abiertas' sigue valiendo para Sin responder, no aca.
        if solo_abiertas and not corte:
            query += ' ' + FILTRO_SOLO_ABIERTAS
        if sql_embudo:
            query += sql_embudo
            params.extend(params_embudo)
        if corte:
            query += (' GROUP BY le.lead_id, le.responsible_user_id, '
                      'le.lead_nombre, le.asesor_nombre, le.pipeline_id, le.status_id')
        query += ' ORDER BY 5 DESC'      # por f_ult_msj_asesor
        c.execute(query, params)
        rows = c.fetchall()
        # Cada mensaje de PERSONA del dia, para saber quien escribio y a que
        # hora (Juan, 26/11, igual que la columna Atendidos del periodo).
        msjs_persona = defaultdict(list)
        if corte and rows:
            c.execute('SELECT lead_id, ts, autor_nombre, user_id FROM mensajes_asesor '
                      'WHERE subdomain = %s AND ts >= %s AND ts < %s AND lead_id = ANY(%s) '
                      "AND NOT (COALESCE(autor_nombre, '') = ANY(%s))",
                      (subdomain, inicio, fin, [r['lead_id'] for r in rows], autos))
            for m in c.fetchall():
                msjs_persona[str(m['lead_id'])].append(m)
        # Asesor y responsable de CADA mensaje en el momento en que se mando,
        # como en el periodo: si el campo Asesor cambio a mitad del dia, cada
        # mensaje se cuenta para quien figuraba entonces.
        historias = _historias_de(c, subdomain, list(msjs_persona)) if msjs_persona else {}
        claves = {l: [f['desde_ts'] for f in fs] for l, fs in historias.items()}
    finally:
        if propia:
            conn.close()

    por_persona, solo_bot = [], []
    # Con horario por dia, cada dia con sus horas; los dias que no se atiende
    # siguen usando el horario general, como siempre.
    por_dia = _dias_lab(PULSE_CONFIG.get(subdomain, {}))
    def en_horario(ts):
        local = _ts_to_local(ts, tz_offset)
        h = _horas_del_dia(local.weekday(), h_ini, h_fin, por_dia) or (h_ini, h_fin)
        return h[0] <= local.hour < h[1]
    for r in rows:
        if corte and r.get('ultimo_de_persona') is not None:
            # Atendido = una persona le escribio en horario, CUALQUIER mensaje
            # del dia, no solo el ultimo: si contesto a las 10 y volvio a
            # escribir a las 21, ya lo atendio en horario. Cuenta para cada
            # persona que le escribio en horario ('asesores').
            en_hora = [m for m in msjs_persona.get(str(r['lead_id']), []) if en_horario(m['ts'])]
            if not en_hora:
                continue
            fila = dict(r)
            fila['f_ult_msj_asesor'] = max(m['ts'] for m in en_hora)
            salida = _fmt_lead_estado(fila, tz_offset, 'f_ult_msj_asesor')
            def quien(m):
                est = _estado_por_turno(historias, claves, str(r['lead_id']), m['ts'], r)
                return _quien_escribio(est.get('asesor_nombre'), m['user_id'], m['autor_nombre'],
                                       est.get('responsible_user_id'))
            salida['asesores'] = sorted({quien(m) for m in en_hora})
            por_persona.append(salida)
            continue
        # El horario se mide sobre la respuesta que cuenta para esa lista: si
        # la persona contesto 09:00 y el bot 22:00, el lead se atendio en
        # horario y no deberia quedar afuera por el mensaje del bot.
        # Si la columna no viniera, se cae al comportamiento viejo —todo cuenta
        # como atendido por una persona— en vez de tirar 500. Separar mal es
        # malo; dejar el tablero sin snapshot es peor.
        up = r.get('ultimo_de_persona', r['f_ult_msj_asesor'])
        de_persona = up is not None
        ts = up if de_persona else r['f_ult_msj_asesor']
        local = _ts_to_local(ts, tz_offset)
        h = _horas_del_dia(local.weekday(), h_ini, h_fin, por_dia) or (h_ini, h_fin)
        if not (h[0] <= local.hour < h[1]):
            continue
        fila = dict(r)
        fila['f_ult_msj_asesor'] = ts
        (por_persona if de_persona else solo_bot).append(
            _fmt_lead_estado(fila, tz_offset, 'f_ult_msj_asesor'))
    return por_persona, solo_bot

def _lista_asesores(subdomain, conn=None):
    propia = conn is None
    if propia:
        conn = get_conn()
    try:
        c = conn.cursor()
        c.execute(
            'SELECT DISTINCT responsible_user_id FROM leads_estado WHERE subdomain = %s AND responsible_user_id IS NOT NULL',
            (subdomain,)
        )
        ids = [row[0] for row in c.fetchall()]
    finally:
        if propia:
            conn.close()
    asesores = [{'id': uid, 'nombre': nombre_asesor(uid)} for uid in ids]
    asesores = [a for a in asesores if a['nombre']]
    return sorted(asesores, key=lambda x: x['nombre'])

def _lista_asesores_campo(subdomain, conn=None):
    """Nombres vistos en el campo custom "Asesor" de esta cuenta.

    Se sacan de los datos y no de una lista fija: es texto que se carga en
    Kommo, asi que entra gente nueva sin avisar. Si la cuenta no tiene el campo
    configurado devuelve vacio y el dashboard no muestra el filtro."""
    if not campo_quien_atendio_de(subdomain):
        return []
    propia = conn is None
    if propia:
        conn = get_conn()
    try:
        c = conn.cursor()
        # Tambien los de la historia: desde que cada respuesta se atribuye al
        # Asesor de su momento, alguien que ya no figura en ningun lead actual
        # puede tener respuestas en el periodo, y tiene que poder filtrarse.
        c.execute(
            'SELECT asesor_nombre FROM tiempos_respuesta '
            'WHERE subdomain = %s AND asesor_nombre IS NOT NULL '
            'UNION '
            'SELECT asesor_nombre FROM leads_cambios '
            'WHERE subdomain = %s AND asesor_nombre IS NOT NULL',
            (subdomain, subdomain)
        )
        nombres = [row[0] for row in c.fetchall() if (row[0] or '').strip()]
    finally:
        if propia:
            conn.close()
    return sorted(nombres)

def _cobertura(subdomain, desde_str, hasta_str, dias_lab, conn=None):
    """Que porcion de los dias LABORABLES del periodo elegido tiene datos.

    Cuando el webhook se cae dejamos de recibir mensajes, pero el dashboard
    igual muestra numeros para esos dias: 'F Ult msj cliente' arrastra fechas
    viejas, asi que un lead que alguien toco en julio genera una fila fechada
    en junio. El resultado es una muestra sesgada — solo los leads que
    volvieron a moverse — con el mismo aspecto que una completa.

    Devolver la cobertura permite decirlo en pantalla en vez de que el hueco
    pase por dato."""
    if not desde_str or not hasta_str:
        return None
    try:
        desde = datetime.strptime(desde_str, '%Y-%m-%d').date()
        hasta = datetime.strptime(hasta_str, '%Y-%m-%d').date()
    except ValueError:
        return None
    if desde > hasta:
        return None

    propia = conn is None
    if propia:
        conn = get_conn()
    try:
        c = conn.cursor()
        # Un dia cuenta si tiene AL MENOS un evento: se pregunta dia por dia
        # con EXISTS sobre el indice (subdomain, capturado_at), en vez de
        # recorrer todos los eventos del periodo. En Camara China eran 27 s de
        # los 65 que tardaba el tablero (19/10).
        c.execute(
            '''SELECT to_char(d, 'YYYY-MM-DD')
                 FROM generate_series(%s::date, %s::date, interval '1 day') AS d
                WHERE EXISTS (SELECT 1 FROM eventos e
                               WHERE e.subdomain = %s
                                 AND e.capturado_at >= to_char(d, 'YYYY-MM-DD')
                                 AND e.capturado_at <  to_char(d + interval '1 day', 'YYYY-MM-DD'))''',
            (desde_str, hasta_str, subdomain)
        )
        con_datos = {r[0] for r in c.fetchall()}
    finally:
        if propia:
            conn.close()

    laborables, cubiertos = 0, 0
    d = desde
    hoy = datetime.utcnow().date()
    while d <= hasta and d <= hoy:
        if d.weekday() in dias_lab:
            laborables += 1
            if d.strftime('%Y-%m-%d') in con_datos:
                cubiertos += 1
        d += timedelta(days=1)

    if not laborables:
        return None
    return {
        'dias_laborables': laborables,
        'dias_con_datos':  cubiertos,
        'pct':             round(cubiertos / laborables * 100),
    }

def _fmt_dias(dias_lab):
    """Los dias laborables como rango: "Lun a Vie" en vez de
    "Lun · Mar · Mié · Jue · Vie".

    La lista con puntos se leia como opciones seleccionables, no como el
    horario que es. Cuando los dias no son consecutivos —que puede pasar— se
    cae a la lista, que ahi si es la unica forma de decirlo."""
    dias = sorted(dias_lab)
    if not dias:
        return '—'
    if len(dias) == 1:
        return DIAS_LABEL[dias[0]]
    if len(dias) == 2:
        return f'{DIAS_LABEL[dias[0]]} y {DIAS_LABEL[dias[1]]}'
    consecutivos = dias == list(range(dias[0], dias[-1] + 1))
    if consecutivos:
        return f'{DIAS_LABEL[dias[0]]} a {DIAS_LABEL[dias[-1]]}'
    return ' · '.join(DIAS_LABEL[d] for d in dias)

# Un dia laborable suelto sin eventos puede ser un feriado o un dia flojo.
# Dos o mas seguidos ya no: eso es el webhook caido.
MAX_DIAS_SIN_DATOS = 1

# Cache de _fecha_minima por cuenta. La consulta recorre TODOS los eventos de
# la cuenta —392.000 en Camara China, 0,8 s medidos— para un dato que cambia
# una vez al dia: el primer dia de la racha continua de captura. Una hora de
# vigencia alcanza y sobra; si el webhook se cae y vuelve, el piso se mueve a
# lo sumo una hora despues, y la caida ya la avisa /health/actividad.
_FECHA_MIN_TTL_SEG = 3600
_fecha_min_cache = {}     # subdomain -> (valor, expira_en)

def _fecha_minima(subdomain, conn=None):
    """Version con cache de _fecha_minima_calc. Ver ahi que calcula."""
    ahora = time.monotonic()
    v = _fecha_min_cache.get(subdomain)
    if v and v[1] > ahora:
        return v[0]
    valor = _fecha_minima_calc(subdomain, conn)
    _fecha_min_cache[subdomain] = (valor, ahora + _FECHA_MIN_TTL_SEG)
    return valor

def _fecha_minima_calc(subdomain, conn=None):
    """Desde cuando la captura viene SIN CORTES para este cliente.

    Antes devolvia MIN(capturado_at): el primer evento que recibimos alguna
    vez. Pero si despues hubo semanas sin recibir nada, ese piso miente. El
    dashboard ofrecia elegir junio como si tuviera datos, cuando tres de los
    cuatro clientes estuvieron oscuros desde fines de mayo hasta el 13 de
    julio: los numeros de junio salian solo de los leads que volvieron a
    moverse en julio, una muestra sesgada con aspecto de completa.

    Se busca entonces el arranque de la racha continua mas reciente, contando
    solo dias laborables. Se calcula, no se fija a mano, para que la proxima
    caida se acomode sola.

    Sigue usando capturado_at y no el timestamp del evento: lo que importa es
    cuando NOSOTROS recibimos, no la fecha que trae el lead (un lead dormido
    puede llegar con fecha de hace anios en el snapshot inicial)."""
    dias_lab = PULSE_CONFIG.get(subdomain, {}).get('dias_laborables', [0, 1, 2, 3, 4])
    # Usa la conexion que le pasan, o abre una propia. Cada conexion a
    # Supabase cuesta ~0,35 s de saludo TLS: el tablero abria seis por carga.
    propia = conn is None
    if propia:
        conn = get_conn()
    try:
        c = conn.cursor()
        # Salta de un dia al siguiente por el indice (subdomain, capturado_at)
        # en vez de leer todos los eventos: una busqueda corta por dia con
        # datos, ~46, contra ~600.000 filas en Camara China. El DISTINCT de
        # antes tardaba 33 s y, con cache de una hora, alguien los pagaba cada
        # hora y en cada deploy (medido el 14/09: 49 s de carga, 33 aca).
        try:
            c.execute('''
                WITH RECURSIVE dias AS (
                    SELECT LEFT(MIN(capturado_at), 10) AS dia
                      FROM eventos WHERE subdomain = %s
                    UNION ALL
                    SELECT (SELECT LEFT(MIN(e.capturado_at), 10)
                              FROM eventos e
                             WHERE e.subdomain = %s
                               AND e.capturado_at >= to_char(dias.dia::date + 1, 'YYYY-MM-DD'))
                      FROM dias
                     WHERE dias.dia IS NOT NULL
                )
                SELECT dia FROM dias WHERE dia IS NOT NULL
            ''', (subdomain, subdomain))
        except Exception as e:
            # Un capturado_at con otro formato rompe el ::date. Mejor lento
            # que sin fecha minima: se vuelve a la consulta de antes.
            print(f'⚠️  fecha minima rapida fallo en {subdomain}: {e}')
            conn.rollback()
            c.execute(
                'SELECT DISTINCT LEFT(capturado_at, 10) FROM eventos WHERE subdomain = %s',
                (subdomain,)
            )
        con_datos = {r[0] for r in c.fetchall() if r[0]}
    finally:
        if propia:
            conn.close()
    if not con_datos:
        return None

    try:
        d = datetime.strptime(max(con_datos), '%Y-%m-%d').date()
        primero = datetime.strptime(min(con_datos), '%Y-%m-%d').date()
    except ValueError:
        return min(con_datos)

    # Se camina hacia atras desde el ultimo dia con datos y se corta al primer
    # hueco real.
    candidato, faltantes = d, 0
    while d >= primero:
        if d.weekday() in dias_lab:
            if d.strftime('%Y-%m-%d') in con_datos:
                candidato, faltantes = d, 0
            else:
                faltantes += 1
                if faltantes > MAX_DIAS_SIN_DATOS:
                    break
        d -= timedelta(days=1)
    return candidato.strftime('%Y-%m-%d')

@app.route('/pulse', methods=['GET', 'POST'])
def pulse():
    subdomain = request.args.get('subdomain', '').strip()
    if not subdomain:
        return "Accede con ?subdomain=nombre", 400

    if request.method == 'POST':
        pw_real = pulse_password(subdomain)
        if pw_real and request.form.get('password', '') == pw_real:
            session[f'pulse_ok_{subdomain}'] = True
            return redirect(url_for('pulse', subdomain=subdomain))
        return render_template('pulse_login.html', subdomain=subdomain, error='Contraseña incorrecta'), 401

    if not pulse_autorizado(subdomain):
        if not pulse_password(subdomain):
            return f'PULSE no tiene contraseña configurada para "{subdomain}" (falta PULSE_PW_{subdomain.upper()})', 500
        return render_template('pulse_login.html', subdomain=subdomain, error=None)

    # El "hoy" para el rango por defecto sale de la zona de la CUENTA, no del
    # navegador. Con toISOString() el rango arrancaba en UTC y en El Salvador
    # (-6) a partir de las 18:00 locales el dashboard ya ofrecia la fecha de
    # mañana. Ademas la cuenta puede estar en otra zona que quien la mira.
    tz = PULSE_CONFIG.get(subdomain, {}).get('tz_offset', 0)
    hoy_cuenta = (datetime.utcnow() + timedelta(hours=tz)).strftime('%Y-%m-%d')
    # La paleta baja del backend en vez de estar escrita a mano en el CSS: asi
    # un color se cambia en un solo lugar y cambia en los tres lados.
    return render_template('pulse.html', subdomain=subdomain, hoy_cuenta=hoy_cuenta,
                           paleta_css=paleta.para_css(), paleta_js=paleta.para_js())

@app.route('/pulse/propuesta')
def pulse_propuesta():
    """Version de prueba de los tres cambios de graficos, con datos reales.

    Existe para que el cliente los vea ANTES de tocar el dashboard: son
    elementos que mira todos los dias, y enterarse del cambio abriendo la
    pantalla es la peor forma de enterarse.

    Usa /pulse/data, o sea los mismos numeros. Lo unico que cambia es como se
    dibujan. Y pide la misma contraseña que el dashboard: muestra los mismos
    datos de clientes."""
    subdomain = request.args.get('subdomain', '').strip()
    if not subdomain or subdomain not in PULSE_CONFIG:
        return f'Subdomain "{subdomain}" no configurado en PULSE', 400
    if not pulse_autorizado(subdomain):
        return redirect(url_for('pulse', subdomain=subdomain))
    return render_template('pulse_propuesta.html', subdomain=subdomain)

@app.route('/pulse/logout')
def pulse_logout():
    subdomain = request.args.get('subdomain', '').strip()
    session.pop(f'pulse_ok_{subdomain}', None)
    # Una cuenta que solo tiene el reporte de cartera vuelve a su login.
    if subdomain in CARTERA and subdomain not in PULSE_CONFIG:
        return redirect(url_for('cartera', subdomain=subdomain))
    return redirect(url_for('pulse', subdomain=subdomain))

# --- Reporte de cartera (/cartera, 02/11) -------------------------------------
# Lo pidio Luis para Celltech: por asesor, cuantas companias y cuantos leads
# (cotizaciones) tiene, con filtros de embudo, etapa y asesor, y al elegir un
# asesor el detalle de sus leads. A diferencia de Pulse no sale de los
# mensajes: es la foto actual de la cuenta y se lee de la API de Kommo.
#
# Celltech tiene ~24.000 leads, ~100 paginas de la API: unos 3 minutos. No
# cabe en un pedido (gunicorn corta a los 120 s), asi que un hilo la lee al
# arrancar el servidor y la refresca cada 15 minutos, y el pedido solo filtra
# lo que ya esta en memoria (~10 MB). Son ~120 pedidos a Kommo cada 15
# minutos, lejos de su limite de 7 por segundo.
#
# La cartera de un asesor son las companias de los leads que trabaja, no las
# que tiene asignadas como responsable de la compania: en Celltech 3.961
# companias estan a nombre de un solo usuario que reparte.
CARTERA_CADA_SEG = 900
CARTERA_REINTENTO_SEG = 120
_cartera = {}                  # sub -> foto de la cuenta (ver _cargar_cartera)
_cartera_hilo = {'hilo': None, 'pid': None}
_cartera_candado = threading.Lock()
_cartera_despertar = threading.Event()
# Por donde va la lectura en curso, para /health/carga (12/11: quedo media
# hora en "Leyendo la cuenta" sin error y no habia forma de ver en que estaba).
_cartera_progreso = {}

def _estado_cartera():
    ahora = int(time.time())
    h = _cartera_hilo['hilo']
    fuera = {'hilo_vivo': bool(h is not None and h.is_alive() and _cartera_hilo['pid'] == os.getpid())}
    for sub in CARTERA:
        foto = _cartera.get(sub) or {}
        prog = _cartera_progreso.get(sub) or {}
        fuera[sub] = {
            'cargando':         bool(foto.get('cargando')),
            'leads_abiertos':   len(foto.get('leads') or []),
            'hace_seg':         ahora - foto['cuando'] if foto.get('cuando') else None,
            'error':            foto.get('error'),
            'lectura_hace_seg': ahora - prog['desde'] if prog.get('desde') else None,
            'leads_leidos':     prog.get('leads_leidos'),
        }
    return fuera

def _kommo_paginas(subdomain, token, ruta, clave):
    """Los elementos de un listado de la API v4, pagina por pagina.

    Generador a proposito: un lead de Kommo con sus campos pesa varios KB y
    juntar las 100 paginas antes de reducirlas eran decenas de MB de golpe."""
    sep = '&' if '?' in ruta else '?'
    for pagina in range(1, 401):
        for intento in range(3):
            try:
                d = _kommo_get(subdomain, token, f'{ruta}{sep}limit=250&page={pagina}')
                break
            except urllib.error.HTTPError as e:
                # 429: Kommo admite 7 pedidos por segundo por cuenta.
                if e.code != 429 or intento == 2:
                    raise
                time.sleep(2)
        if not d:
            return
        yield from d.get('_embedded', {}).get(clave, [])
        if 'next' not in d.get('_links', {}):
            return

def _cargar_cartera(subdomain):
    """La foto de la cuenta: leads abiertos, companias, usuarios y embudos."""
    token = _token_kommo(subdomain)
    if not token:
        raise RuntimeError(f'falta KOMMO_TOKEN_{subdomain.upper()}')
    campo = CARTERA[subdomain].get('campo_tipo')

    usuarios = {u['id']: u['name'] for u in _kommo_paginas(subdomain, token, '/api/v4/users', 'users')}
    crudos = (_kommo_get(subdomain, token, '/api/v4/leads/pipelines') or {}).get('_embedded', {}).get('pipelines', [])
    embudos = [{'id': p['id'], 'nombre': p['name'],
                'etapas': [{'id': s['id'], 'nombre': s['name']}
                           for s in p['_embedded']['statuses'] if s['id'] not in (142, 143)]}
               for p in sorted(crudos, key=lambda p: p.get('sort', 0))]
    # 'Company name not specified' es lo que Kommo pone cuando la compania se
    # creo sin nombre.
    companias = {c['id']: ('Compañía sin nombre' if (c.get('name') or '').strip() in ('', 'Company name not specified')
                           else c['name'].strip())
                 for c in _kommo_paginas(subdomain, token, '/api/v4/companies', 'companies')}

    # Solo los abiertos: ganados y perdidos ya no son negocios que se trabajan.
    leads = []
    for i, l in enumerate(_kommo_paginas(subdomain, token, '/api/v4/leads?with=companies', 'leads')):
        if i % 250 == 0:
            _cartera_progreso[subdomain] = {'leads_leidos': i, 'desde': _cartera_progreso.get(subdomain, {}).get('desde')}
        if l['status_id'] in (142, 143):
            continue
        cs = (l.get('_embedded') or {}).get('companies') or []
        tipo = None
        if campo:
            for v in l.get('custom_fields_values') or []:
                if v.get('field_id') == campo and v.get('values'):
                    tipo = str(v['values'][0].get('value') or '').strip() or None
        leads.append((l['id'], l.get('name') or '', l.get('responsible_user_id'),
                      l['pipeline_id'], l['status_id'], cs[0]['id'] if cs else None, tipo))
    return {'leads': leads, 'companias': companias, 'usuarios': usuarios,
            'embudos': embudos, 'cuando': int(time.time()), 'error': None}

def _refrescar_cartera(subdomain):
    previo = _cartera.get(subdomain) or {}
    previo['cargando'] = True
    _cartera[subdomain] = previo
    _cartera_progreso[subdomain] = {'leads_leidos': 0, 'desde': int(time.time())}
    try:
        _cartera[subdomain] = _cargar_cartera(subdomain)
    except Exception as e:
        # Se conserva la foto anterior: datos de hace media hora sirven mas
        # que una pantalla de error.
        previo['error'] = f'{type(e).__name__}: {e}'[:200]
        previo['reintento'] = time.time() + CARTERA_REINTENTO_SEG
        print(f'⚠️ cartera {subdomain}: {e}')
    finally:
        _cartera[subdomain]['cargando'] = False

def _bucle_cartera():
    while True:
        ahora = time.time()
        for sub in CARTERA:
            foto = _cartera.get(sub) or {}
            if foto.get('reintento', 0) > ahora:
                continue
            if foto.get('cuando') and ahora - foto['cuando'] < CARTERA_CADA_SEG:
                continue
            _refrescar_cartera(sub)
        _cartera_despertar.wait(30)
        _cartera_despertar.clear()

def _asegurar_cartera():
    with _cartera_candado:
        h = _cartera_hilo
        if h['pid'] == os.getpid() and h['hilo'] is not None and h['hilo'].is_alive():
            return
        hilo = threading.Thread(target=_bucle_cartera, daemon=True, name='cartera-kommo')
        hilo.start()
        h['hilo'], h['pid'] = hilo, os.getpid()

@app.route('/cartera', methods=['GET', 'POST'])
def cartera():
    subdomain = request.args.get('subdomain', '').strip()
    if subdomain not in CARTERA:
        return f'La cuenta "{subdomain}" no tiene reporte de cartera', 400
    accion = url_for('cartera', subdomain=subdomain)
    if request.method == 'POST':
        pw_real = pulse_password(subdomain)
        if pw_real and request.form.get('password', '') == pw_real:
            session[f'pulse_ok_{subdomain}'] = True
            return redirect(accion)
        return render_template('pulse_login.html', subdomain=subdomain, accion=accion,
                               error='Contraseña incorrecta'), 401
    if not pulse_autorizado(subdomain):
        if not pulse_password(subdomain):
            return f'Falta la contraseña de "{subdomain}" (PULSE_PW_{subdomain.upper()})', 500
        return render_template('pulse_login.html', subdomain=subdomain, accion=accion, error=None)
    _asegurar_cartera()
    return render_template('cartera.html', subdomain=subdomain,
                           nombre=CARTERA[subdomain]['nombre'],
                           con_tipo=bool(CARTERA[subdomain].get('campo_tipo')),
                           paleta_css=paleta.para_css())

def _entero(valor):
    valor = (valor or '').strip()
    return int(valor) if valor.lstrip('-').isdigit() else None

@app.route('/cartera/data')
def cartera_data():
    subdomain = request.args.get('subdomain', '').strip()
    if subdomain not in CARTERA:
        return jsonify({'error': 'cuenta sin reporte de cartera'}), 400
    if not pulse_autorizado(subdomain) and not _token_admin_ok():
        return jsonify({'error': 'No autorizado'}), 401
    _asegurar_cartera()

    foto = _cartera.get(subdomain) or {}
    if not foto.get('cuando'):
        _cartera_despertar.set()
        return jsonify({'cargando': True, 'error': foto.get('error')})

    # Sin ?embudo arranca en el configurado; ?embudo=todos los junta.
    crudo = request.args.get('embudo')
    embudo = CARTERA[subdomain].get('embudo_inicial') if crudo is None else _entero(crudo)
    etapa = _entero(request.args.get('etapa')) if embudo else None
    asesor = _entero(request.args.get('asesor'))
    tipo = (request.args.get('tipo') or '').strip()

    usuarios, companias = foto['usuarios'], foto['companias']
    nombres_emb = {e['id']: e['nombre'] for e in foto['embudos']}
    nombres_eta, orden = {}, {}
    for i, e in enumerate(foto['embudos']):
        for j, s in enumerate(e['etapas']):
            nombres_eta[(e['id'], s['id'])] = s['nombre']
            orden[(e['id'], s['id'])] = (i, j)

    def pasa(l, con_asesor=True):
        return ((not embudo or l[3] == embudo) and (not etapa or l[4] == etapa)
                and (not tipo or (l[6] or 'Sin tipo') == tipo)
                and (not con_asesor or not asesor or l[2] == asesor))

    # La tabla por asesor no aplica el filtro de asesor: el elegido se resalta
    # y los demas siguen a la vista para comparar. Los totales si lo aplican.
    por = {}
    for l in foto['leads']:
        if not pasa(l, con_asesor=False):
            continue
        r = por.setdefault(l[2], {'leads': 0, 'companias': set(), 'sin_compania': 0})
        r['leads'] += 1
        if l[5]:
            r['companias'].add(l[5])
        else:
            r['sin_compania'] += 1
    if asesor:
        por_total = {asesor: por[asesor]} if asesor in por else {}
    else:
        por_total = por
    todas = set().union(*(r['companias'] for r in por_total.values())) if por_total else set()
    filas = sorted(({'asesor_id': uid, 'asesor': usuarios.get(uid) or f'Usuario {uid}',
                     'leads': r['leads'], 'companias': len(r['companias']),
                     'sin_compania': r['sin_compania']} for uid, r in por.items()),
                   key=lambda f: (-f['leads'], f['asesor']))

    detalle = None
    if asesor:
        sel = [l for l in foto['leads'] if pasa(l)]
        sel.sort(key=lambda l: (orden.get((l[3], l[4]), (99, 99)),
                                (companias.get(l[5]) or '~').lower(), l[1].lower()))
        detalle = [{'id': l[0], 'nombre': l[1] or f'Lead #{l[0]}',
                    'compania': companias.get(l[5]) if l[5] else None,
                    'embudo': nombres_emb.get(l[3], f'Embudo {l[3]}'),
                    'etapa': nombres_eta.get((l[3], l[4]), f'Etapa {l[4]}'),
                    'tipo': l[6]} for l in sel]

    # Las opciones de los filtros salen de toda la cuenta, no de lo filtrado:
    # si no, al elegir un asesor desaparecerian los demas de la lista.
    con_leads = {l[2] for l in foto['leads']}
    tipos = sorted({l[6] or 'Sin tipo' for l in foto['leads']}) if CARTERA[subdomain].get('campo_tipo') else []
    return jsonify({
        'cargando': bool(foto.get('cargando')),
        'actualizado_hace_seg': int(time.time() - foto['cuando']),
        'error': foto.get('error'),
        'filtros': {'embudo': embudo, 'etapa': etapa, 'asesor': asesor, 'tipo': tipo or None},
        'embudos': foto['embudos'],
        'asesores': sorted(({'id': u, 'nombre': usuarios.get(u) or f'Usuario {u}'} for u in con_leads),
                           key=lambda a: a['nombre'].lower()),
        'tipos': tipos,
        'total': {'asesores': len(por_total), 'leads': sum(r['leads'] for r in por_total.values()),
                  'companias': len(todas)},
        'filas': filas,
        'detalle': detalle,
        'crm': f'https://{subdomain}.kommo.com',
    })

@app.route('/pulse/snapshot')
def pulse_snapshot():
    """Solo las dos tarjetas de "ahora mismo", para refrescarlas solas.

    Existe para no reconsultar el dashboard entero cada minuto y medio. El
    resto de la pantalla depende del rango de fechas y no cambia si nadie toca
    el filtro; el snapshot si cambia, y hasta ahora habia que recargar la
    pagina para enterarse.

    Recibe los mismos filtros que /pulse/data. Si recibiera otros, el numero
    de la tarjeta dejaria de coincidir con la lista que se abre debajo."""
    subdomain = request.args.get('subdomain', '').strip()
    if not subdomain or subdomain not in PULSE_CONFIG:
        return jsonify({'error': 'subdomain no configurado'}), 400
    if not pulse_autorizado(subdomain):
        return jsonify({'error': 'No autorizado'}), 401

    cfg       = PULSE_CONFIG[subdomain]
    tz_offset = cfg['tz_offset']
    h_ini, h_fin = cfg['horario']

    asesor_ids = sorted({
        int(p) for crudo in request.args.getlist('asesor')
        for p in str(crudo).split(',') if p.strip().lstrip('-').isdigit()
    })
    # Ganados y perdidos quedan SIEMPRE fuera del bloque de operacion (15/09).
    # La casilla "Incluir conversaciones cerradas" controla el cierre del chat
    # en Kommo, que es lo que dice su nombre: antes filtraba la etapa del lead
    # y se confundia justo con ese cierre.
    solo_abiertas = True
    incluir_conv_cerradas = request.args.get('incluir_cerradas', '').strip() == '1'
    embudos_sel = sorted({
        int(p.strip()) for crudo in request.args.getlist('embudo')
        for p in str(crudo).split(',') if p.strip().isdigit()
    })
    etapas_sel = sorted({
        p.strip() for crudo in request.args.getlist('etapa')
        for p in str(crudo).split(',') if p.strip() and ':' in p
    })
    sql_embudo, params_embudo = _filtro_embudo(embudos_sel, etapas_sel)

    # UNA conexion para todo el refresco. Abria cinco —corte, fecha minima,
    # sin responder, atendidos, nombres— y cada una paga ~0,35 s de saludo TLS
    # contra Supabase; y esto corre cada 90 segundos por pestaña abierta.
    conn = get_conn()
    # Solo lecturas, y cada una suelta su bloqueo al terminar. Sin esto la
    # conexion compartida retiene los bloqueos de lectura de cada tabla hasta
    # el final, y se cruza con el init_db del proceso nuevo en cada deploy.
    conn.autocommit = True
    try:
        corte = _corte_salientes(conn.cursor(cursor_factory=RealDictCursor), subdomain)
        fecha_min = _fecha_minima(subdomain, conn)
        piso = _local_date_to_ts(fecha_min, tz_offset) if fecha_min else None

        bloque = _bloque_ahora(subdomain, tz_offset, h_ini, h_fin, corte, piso, conn,
                               asesor_ids, solo_abiertas, sql_embudo, params_embudo,
                               incluir_conv_cerradas=incluir_conv_cerradas)
    finally:
        conn.close()
    return jsonify(bloque)

@app.route('/pulse/data')
def pulse_data():
    subdomain = request.args.get('subdomain', '').strip()
    if not subdomain or subdomain not in PULSE_CONFIG:
        return jsonify({'error': f'Subdomain "{subdomain}" no configurado en PULSE'}), 400
    if not pulse_autorizado(subdomain) and not _token_admin_ok():
        return jsonify({'error': 'No autorizado'}), 401

    # Perfil de tiempos: cuanto tarda cada tramo de esta respuesta, medido en
    # el servidor. Se devuelve con ?perfil=1. Existe porque "el tablero tarda"
    # no dice si es la base, la red, el calculo o el navegador, y cada uno se
    # arregla distinto. Se mide siempre (cuesta nada) y se muestra si se pide.
    perfil = request.args.get('perfil') == '1'
    tiempos = {}
    _t = [time.perf_counter()]
    def _marca(nombre):
        ahora = time.perf_counter()
        tiempos[nombre] = round(ahora - _t[0], 3)
        _t[0] = ahora

    cfg       = PULSE_CONFIG[subdomain]
    tz_offset = cfg['tz_offset']
    h_ini, h_fin = cfg['horario']
    dias_lab  = _dias_lab(cfg)
    franjas   = cfg['franjas']

    desde_str = (request.args.get('desde') or '').strip() or None
    hasta_str = (request.args.get('hasta') or '').strip() or None
    # Fechas mal escritas (un link armado a mano, un filtro viejo): un aviso
    # claro y no un error 500 en medio del calculo (27/10). Si vienen al
    # reves, se dan vuelta: es lo que la persona quiso decir.
    for valor in (desde_str, hasta_str):
        if valor:
            try:
                datetime.strptime(valor, '%Y-%m-%d')
            except ValueError:
                return jsonify({'error': f'La fecha "{valor[:20]}" no es válida. Elige las fechas de nuevo en el calendario.'}), 400
    if desde_str and hasta_str and desde_str > hasta_str:
        desde_str, hasta_str = hasta_str, desde_str
    # Varios responsables a la vez (pedido de Ana). Se acepta repetido
    # (?asesor=1&asesor=2) y separado por comas, porque la URL la arma el
    # dashboard pero tambien la pega gente a mano.
    asesor_ids = []
    for crudo in request.args.getlist('asesor'):
        for parte in str(crudo).split(','):
            parte = parte.strip()
            if not parte:
                continue
            try:
                asesor_ids.append(int(parte))
            except ValueError:
                # Un id invalido se ignora en vez de romper el dashboard: el
                # filtro es una comodidad, no algo por lo que valga un 500.
                pass
    asesor_ids = sorted(set(asesor_ids))

    # Filtro por el campo custom "Asesor": son nombres, no ids, porque es texto
    # libre cargado en Kommo y no hay un id detras.
    asesores_nombre = sorted({
        p.strip()
        for crudo in request.args.getlist('asesor_nombre')
        for p in str(crudo).split('||')      # '||' y no coma: hay apellidos compuestos
        if p.strip()
    })
    fuera_horario = request.args.get('modo', 'laboral').strip() == 'fuera_horario'
    # Ganados y perdidos quedan SIEMPRE fuera del bloque de operacion (15/09).
    # La casilla "Incluir conversaciones cerradas" controla el cierre del chat
    # en Kommo, que es lo que dice su nombre: antes filtraba la etapa del lead
    # y se confundia justo con ese cierre.
    solo_abiertas = True
    incluir_conv_cerradas = request.args.get('incluir_cerradas', '').strip() == '1'

    # Embudos tildados enteros, y etapas sueltas como "pipeline:status".
    embudos_sel = []
    for crudo in request.args.getlist('embudo'):
        for p in str(crudo).split(','):
            if p.strip().isdigit():
                embudos_sel.append(int(p.strip()))
    embudos_sel = sorted(set(embudos_sel))
    etapas_sel = sorted({
        p.strip() for crudo in request.args.getlist('etapa')
        for p in str(crudo).split(',')
        if p.strip() and ':' in p
    })
    sql_embudo, params_embudo = _filtro_embudo(embudos_sel, etapas_sel)

    desde_ts = _local_date_to_ts(desde_str, tz_offset) if desde_str else None
    hasta_ts = (_local_date_to_ts(hasta_str, tz_offset) + 86399) if hasta_str else None

    _marca('parametros')
    conn = get_conn()
    # Solo lecturas. Con autocommit cada consulta suelta su bloqueo al
    # terminar, como cuando cada una tenia su conexion. Sin esto, la conexion
    # compartida retiene los bloqueos de lectura de todas las tablas que ya
    # leyo hasta el final de la carga (~3 s), y en un deploy se cruza con los
    # ALTER de init_db del proceso nuevo: "deadlock detected", 04/09.
    conn.autocommit = True
    _marca('conexion')
    try:
        c = conn.cursor(cursor_factory=RealDictCursor)
        # Frontera entre los dos metodos de medicion. Ver _corte_salientes.
        corte = _corte_salientes(c, subdomain)
        _marca('corte')
        # DISTINCT ON: si el asesor manda varios mensajes seguidos respondiendo
        # al MISMO mensaje del cliente, cada uno actualiza f_ult_msj_asesor y
        # generaba una fila "respuesta" separada, inflando el conteo. Nos
        # quedamos solo con la primera respuesta (f_ult_msj_asesor mas chico)
        # por cada mensaje distinto del cliente.
        # inicio_espera: desde cuando espera REALMENTE el cliente. Es el primer
        # mensaje suyo sin responder; 'F Ult msj cliente' guarda el ULTIMO, y
        # medir desde ahi subestima la espera (medido en produccion: 2.3x en la
        # mediana, 3.1x en el p90).
        #
        # Se toma el MAS TEMPRANO de las dos fuentes, no solo el nuestro. Las
        # dos son validas y ninguna es completa: si Kommo dice que el cliente
        # escribio 08:30 y el primer mensaje que capturamos es 09:15, el cliente
        # empezo a esperar 08:30 — ese mensaje existio aunque no lo hayamos
        # guardado. En 20 de 100 filas revisadas de corepowerconsulting nuestro
        # dato llegaba tarde, subestimando 27 minutos en la mediana y hasta 45.
        # LEAST ignora NULL, asi que cubre solo el caso de tener uno de los dos.
        query = '''
            SELECT DISTINCT ON (lead_id, f_ult_msj_cliente)
                lead_id, f_ult_msj_cliente, f_ult_msj_asesor, responsible_user_id, lead_nombre,
                asesor_nombre,
                f_primer_msj_cliente,
                LEAST(f_primer_msj_cliente, f_ult_msj_cliente) AS inicio_espera
            FROM tiempos_respuesta
            WHERE subdomain = %s
              AND f_ult_msj_cliente IS NOT NULL
              AND f_ult_msj_asesor  IS NOT NULL
              AND f_ult_msj_asesor > f_ult_msj_cliente
              AND (f_ult_msj_asesor - f_ult_msj_cliente) <= %s
        '''
        params = [subdomain, GAP_REACTIVACION_SEG]
        # Desde el corte manda el mensaje real y no el campo de fecha. El "<"
        # es lo que evita contar dos veces: cada respuesta cae en un metodo y
        # en uno solo, partida por CUANDO se respondio.
        if corte:
            query += ' AND f_ult_msj_asesor < %s'
            params.append(corte)
        if desde_ts is not None:
            query += ' AND LEAST(f_primer_msj_cliente, f_ult_msj_cliente) >= %s'
            params.append(desde_ts)
        if hasta_ts is not None:
            query += ' AND LEAST(f_primer_msj_cliente, f_ult_msj_cliente) <= %s'
            params.append(hasta_ts)
        if asesor_ids:
            query += ' AND responsible_user_id = ANY(%s)'
            params.append(asesor_ids)
        # Filtro por quien atendio de verdad. Es independiente del de
        # responsable: en Camara China los dos responden preguntas distintas
        # —"que hizo el usuario Ventas" contra "que hizo Ivis"— y se pueden
        # combinar.
        if asesores_nombre:
            query += ' AND asesor_nombre = ANY(%s)'
            params.append(asesores_nombre)
        # El embudo vive en leads_estado, no en tiempos_respuesta: se acota con
        # una subconsulta, igual que hace el interruptor de "solo abiertas".
        if sql_embudo:
            query += (' AND lead_id IN (SELECT lead_id FROM leads_estado '
                      'WHERE subdomain = %s' + sql_embudo + ')')
            params.append(subdomain)
            params.extend(params_embudo)
        query += ' ORDER BY lead_id, f_ult_msj_cliente, f_ult_msj_asesor ASC'
        # Si el periodo entero es posterior al corte, esta consulta no puede
        # devolver nada: mide solo respuestas ANTERIORES al corte
        # (f_ult_msj_asesor < corte), y el inicio de la espera es siempre
        # menor que la respuesta. Se salta: eran 0,6 s en Camara China para
        # traer una lista vacia, y es el caso comun porque el rango por
        # defecto es reciente.
        if corte and desde_ts is not None and desde_ts >= corte:
            rows = []
        else:
            c.execute(query, params)
            rows = c.fetchall()

        # Nombre de respaldo para los leads que Kommo nunca bautizo. Se piden
        # SOLO los que hacen falta: gruporegalado tiene decenas de miles de
        # mensajes y traerlos todos para completar unos cientos de nombres
        # cargaria la consulta del dashboard sin necesidad.
        #
        # DISTINCT ON ... ORDER BY ts DESC toma el nombre mas reciente: si el
        # contacto se renombro en Kommo, vale el ultimo.
        # Lo que ocurrio DESDE el corte se mide con los mensajes propios.
        _marca('consulta_campos')
        # El periodo anterior se decide ANTES de leer: los dos periodos
        # comparten una sola carga, desde el inicio del anterior. Si cada uno
        # cargara desde su propio inicio, la clave del cache cambiaria entre
        # una llamada y otra y se armaria todo dos veces por pedido.
        #
        # Si una parte del periodo anterior cae antes de que tuvieramos datos
        # confiables (el corte de la captura o la fecha minima de la cuenta),
        # se compara contra la parte que si hay, siempre que cubra al menos
        # la mitad (19/10, Camara China: con 30 dias el anterior empezaba el
        # 19/08 y la captura el 24/08, y el tablero entero quedaba sin
        # comparacion). Todo lo que se compara son porcentajes y medianas, que
        # no dependen de cuantos dias tenga el periodo; la pantalla muestra las
        # fechas reales ("vs 1 sep – 18 sep").
        rango_antes = None
        if corte and desde_ts is not None and hasta_ts is not None:
            largo = hasta_ts - desde_ts + 1
            fmin = _fecha_minima(subdomain, conn)
            piso_antes = max(corte, _local_date_to_ts(fmin, tz_offset) if fmin else corte)
            inicio_antes = max(desde_ts - largo, piso_antes)
            if desde_ts - inicio_antes >= largo / 2:
                rango_antes = (inicio_antes, desde_ts - 1)
        desde_carga = rango_antes[0] if rango_antes else desde_ts
        registros_msj = _registros_de_mensajes(
            c, subdomain, corte, tz_offset, h_ini, h_fin, dias_lab,
            fuera_horario, desde_ts, hasta_ts, asesor_ids, asesores_nombre,
            embudos_sel, etapas_sel, desde_carga=desde_carga)
        _marca('registros_mensajes')

        # El periodo anterior, de la misma duracion y con los mismos filtros
        # (16/10): cada cifra del tablero se compara contra el. Sale SOLO de
        # los mensajes —no de los campos de Kommo—, asi que si ese periodo cae
        # antes del corte de la cuenta no se compara contra nada: el tablero
        # dice "sin datos del periodo anterior". Es barato: los turnos ya
        # estan armados y solo se filtran por otras fechas.
        # Convertidos del periodo y clientes por hora (16/10).
        # Se reusan 3 minutos por combinacion de filtros (19/10): recorren
        # todos los mensajes del periodo —5 s en Camara China— y son numeros
        # del periodo, que no necesitan estar al segundo.
        clave_per = (subdomain, desde_ts, hasta_ts, tuple(sorted(asesor_ids or ())),
                     tuple(sorted(asesores_nombre or ())), tuple(sorted(map(str, embudos_sel or ()))),
                     tuple(sorted(etapas_sel or ())), tz_offset)
        convertidos, mensajes, mapa_clientes = _con_cache(_periodo_cache, clave_per, PERIODO_CACHE_SEG, lambda: (
            _convertidos(c, subdomain, desde_ts, hasta_ts, asesor_ids,
                         asesores_nombre, embudos_sel, etapas_sel, msj_por_venta=True),
            _mensajes_por_asesor(c, subdomain, desde_ts, hasta_ts, asesor_ids,
                                 asesores_nombre, embudos_sel, etapas_sel),
            _clientes_por_hora(c, subdomain, tz_offset, desde_ts, hasta_ts,
                               asesor_ids, sql_embudo, params_embudo)))
        _marca('convertidos')

        registros_antes = None
        if rango_antes:
            registros_antes = _registros_de_mensajes(
                c, subdomain, corte, tz_offset, h_ini, h_fin, dias_lab,
                fuera_horario, rango_antes[0], rango_antes[1], asesor_ids,
                asesores_nombre, embudos_sel, etapas_sel, desde_carga=desde_carga)
        _marca('periodo_anterior')

        # Lo que se ofrece en el selector: solo embudos con leads de verdad.
        lista_embudos = _embudos_con_leads(c, subdomain)
        _marca('embudos')

        nombres_cliente = {}
        faltantes = list(
            {r['lead_id'] for r in rows if not (r['lead_nombre'] or '').strip()}
            | {r['lead_id'] for r in registros_msj if not r['lead_nombre']})
        if faltantes:
            # Aca se reusa el cursor ya abierto en vez de _completar_nombres,
            # que abre su propia conexion: estamos adentro del bloque que ya
            # tiene una.
            c.execute(SQL_NOMBRES_CLIENTE, (subdomain, faltantes))
            nombres_cliente = {r['lead_id']: r['cliente_nombre'] for r in c.fetchall()}
        _marca('nombres_cliente')
    except Exception as e:
        print(f'❌ PULSE /data query: {e}')
        conn.close()
        return jsonify({'error': str(e)}), 500
    # La conexion sigue ABIERTA a proposito: la usan tambien fecha minima, sin
    # responder, atendidos hoy, nombres y cobertura, mas abajo. Antes cada una
    # abria la suya —seis por carga— y cada conexion a Supabase paga ~0,35 s
    # de saludo TLS: 1,8 s de una carga de 6 eran apretones de manos. Se cierra
    # en el finally del bloque que sigue.

    try:
        registros = []
        con_inicio_real = 0
        for row in rows:
            inicio = row['inicio_espera']
            dt_cliente = _ts_to_local(inicio, tz_offset)
            en_horario = _en_horario_laboral(dt_cliente, h_ini, h_fin, dias_lab)

            if fuera_horario:
                # Solo mensajes que llegaron FUERA del horario configurado,
                # medidos en tiempo real de reloj (sin saltar horas no
                # laborables, al reves del calculo de "tiempo efectivo").
                if en_horario:
                    continue
                efectivo = row['f_ult_msj_asesor'] - inicio
            else:
                efectivo = _calc_tiempo_efectivo(
                    inicio, row['f_ult_msj_asesor'],
                    tz_offset, h_ini, h_fin, dias_lab
                )

            if row['f_primer_msj_cliente'] is not None:
                con_inicio_real += 1

            registros.append({
                'lead_id':          row['lead_id'],
                # El nombre propio del lead manda: "Mariano Hernandez -
                # Tradicion Burguer" dice mas que solo el nombre del contacto.
                # El del mensaje entra unicamente cuando el lead no tiene.
                'lead_nombre':      (row['lead_nombre'] or '').strip()
                                    or nombres_cliente.get(row['lead_id']),
                'inicio_espera':    inicio,
                'efectivo_seg':      efectivo,
                'responsible_user_id': row['responsible_user_id'],
                'asesor_nombre':    (row['asesor_nombre'] or '').strip() or None,
            })

        # Las filas medidas con los mensajes se suman a las viejas. No se
        # solapan: la consulta vieja se corto en f_ult_msj_asesor < corte y
        # estas empiezan ahi.
        for r in registros_msj:
            if not r['lead_nombre']:
                r['lead_nombre'] = nombres_cliente.get(r['lead_id'])
        registros.extend(registros_msj)

        # El numero grande, la distribucion y la tendencia miden la atencion de
        # una PERSONA. Los turnos que cerro un bot se sacan aca y no antes,
        # porque el ranking si los muestra: se pidio ver al bot como un asesor
        # mas, con su volumen y su tiempo.
        #
        # Si entraran al numero grande lo volverian inutil: en tucoytico el
        # Salesbot contesta en 4 segundos y son 505 de 1.215 turnos, asi que la
        # mediana caeria de 1h 01m a 3m 38s. Seria cierto y no querria decir
        # nada, porque el cliente sigue esperando a una persona.
        registros_persona = [r for r in registros if not r.get('respondio_auto')]

        # Consolidado POR LEAD, no por respuesta. Antes cada respuesta era una
        # fila, asi que un mismo lead aparecia varias veces en la lista: en
        # corepowerconsulting el lead 9872182 ocupaba tres de los cinco puestos.
        # Eso no informa nada — es la misma conversacion en curso, y en una
        # conversacion los tiempos varian segun cuando conteste el cliente.
        #
        # Se promedian las ULTIMAS respuestas de cada lead: describe como se
        # viene atendiendo esa conversacion en vez de un caso suelto, que puede
        # ser un pico aislado.
        por_lead = defaultdict(list)
        for r in registros_persona:
            por_lead[r['lead_id']].append(r)

        consolidado = []
        for rs in por_lead.values():
            rs.sort(key=lambda x: x['inicio_espera'], reverse=True)
            ultimas = rs[:TOP_ULTIMAS_RESPUESTAS]
            fila = dict(ultimas[0])          # la mas reciente: nombre, fecha, asesor
            # Mediana y no promedio (pedido de Ana): con 5 valores, una sola
            # respuesta muy lenta arrastra el promedio y el lead aparece entre
            # los peores por un caso aislado. La mediana describe como se viene
            # atendiendo la conversacion. Es el mismo criterio que ya usa el
            # ranking por responsable.
            fila['efectivo_seg'] = _pctl([x['efectivo_seg'] for x in ultimas], 50)
            fila['respuestas']   = len(ultimas)
            consolidado.append(fila)

        # Se filtra ANTES de ordenar y cortar: filtrar despues del top 10
        # dejaria listas de dos o tres filas sin motivo visible.
        comparables = [r for r in consolidado
                       if r['respuestas'] >= MIN_RESPUESTAS_EXTREMOS]
        top_lentos  = sorted(comparables, key=lambda r: r['efectivo_seg'], reverse=True)[:10]
        top_rapidos = sorted(comparables, key=lambda r: r['efectivo_seg'])[:10]

        daily = defaultdict(list)
        daily_asesor = defaultdict(lambda: defaultdict(list))
        for r in registros_persona:
            dia = _ts_to_local(r['inicio_espera'], tz_offset).strftime('%Y-%m-%d')
            daily[dia].append(r['efectivo_seg'])
            # Se guardan los segundos y no un contador: con la lista se puede
            # sacar la cantidad Y la mediana del dia de cada persona, que es lo
            # que hace falta para comparar un dia contra otro.
            #
            # Apilar por responsable pierde sentido con UNO solo elegido: seria
            # una sola serie del mismo color que el total. Con varios sigue
            # sirviendo, que es justo para lo que se pidio la seleccion multiple.
            if len(asesor_ids) != 1:
                daily_asesor[dia][asesor_de_registro(r) or 'Sin asignar'].append(
                    r['efectivo_seg'])

        dias_ordenados = sorted(daily.items())[-30:]
        # mediana_seg y no solo el promedio: el numero grande de la pantalla es
        # la mediana, y la linea del grafico venia dibujando el promedio sobre
        # los mismos datos. Quien comparaba los dos numeros veia una diferencia
        # de horas y concluia que uno estaba roto. El promedio se sigue mandando
        # para el tooltip, donde ver los dos juntos si informa.
        def _por_franja(segs):
            cuenta = [0] * len(franjas)
            for x in segs:
                cuenta[_get_franja_idx(x, franjas)] += 1
            return cuenta

        tendencia = [
            {
                'fecha':      dia,
                'mediana_seg': _pctl(v, 50),
                'promedio_seg': round(sum(v) / len(v)),
                'promedio_h': round(sum(v) / len(v) / 3600, 1),
                'total':      len(v),
                # Para las mini tendencias de las cifras (16/10): el p90 y el
                # reparto por franja de cada dia.
                'p90_seg':    _pctl(v, 90),
                'franjas':    _por_franja(v),
            }
            for dia, v in dias_ordenados
        ]

        # Mediana diaria de cada asesor en los ultimos 14 dias del periodo,
        # para la columna "Ultimas 2 semanas" (16/10). None cuando ese dia no
        # respondio: la linea queda cortada en vez de bajar a cero. El bot va
        # incluido porque tambien tiene su fila en la tabla.
        dias_serie = [dia for dia, _ in dias_ordenados][-14:]
        serie_asesor = defaultdict(lambda: defaultdict(list))
        for r in registros:
            dia = _ts_to_local(r['inicio_espera'], tz_offset).strftime('%Y-%m-%d')
            if dia in dias_serie:
                serie_asesor[asesor_de_registro(r) or SIN_ASIGNAR][dia].append(r['efectivo_seg'])

        # Cuando nos demoramos (16/10): mediana por dia de la semana y hora de
        # llegada del cliente. Es lo que sirve para decidir turnos. Solo las
        # celdas con al menos MIN_MUESTRA_MAPA respuestas: con dos, la mediana
        # es suerte y pintaria un falso rojo.
        celdas = defaultdict(list)
        for r in registros_persona:
            local = _ts_to_local(r['inicio_espera'], tz_offset)
            celdas[(local.weekday(), local.hour)].append(r['efectivo_seg'])
        mapa_horas = [
            {'d': d_, 'h': h_, 'mediana_seg': _pctl(v, 50), 'n': len(v)}
            for (d_, h_), v in sorted(celdas.items()) if len(v) >= MIN_MUESTRA_MAPA
        ]

        tendencia_por_asesor = None
        if len(asesor_ids) != 1:
            dias = [dia for dia, _ in dias_ordenados]
            nombres = sorted({n for dia in dias for n in daily_asesor[dia]})

            # Con siete series apiladas no se puede seguir ninguna: el ojo no
            # distingue siete colores en barras de 20px. Se dejan las que mas
            # respondieron y el resto se junta en "Otros", que sigue sumando al
            # total pero no agrega una raya de color mas.
            if len(nombres) > MAX_SERIES_TENDENCIA:
                por_volumen = sorted(
                    nombres,
                    key=lambda n: -sum(len(daily_asesor[d].get(n, [])) for d in dias))
                principales = por_volumen[:MAX_SERIES_TENDENCIA]
                resto = set(por_volumen[MAX_SERIES_TENDENCIA:])
                for dia in dias:
                    juntos = [s for n in resto for s in daily_asesor[dia].get(n, [])]
                    for n in resto:
                        daily_asesor[dia].pop(n, None)
                    if juntos:
                        # Se juntan los SEGUNDOS, no las medianas: promediar
                        # medianas de personas distintas no da ningun numero.
                        daily_asesor[dia][OTROS] = juntos
                nombres = principales + ([OTROS] if any(OTROS in daily_asesor[d] for d in dias) else [])
            # Los colores —y el porque de cada uno— viven en paleta.py.
            # Cada serie lleva las dos lecturas del mismo dia:
            #   data       cuantas respondio  -> barras apiladas
            #   mediana_seg cuanto tardo      -> una linea por persona
            #
            # Las medianas NO se apilan: sumar la mediana de dos personas no da
            # ningun numero con sentido. Por eso el modo "tiempo" del grafico
            # dibuja lineas y no barras.
            #
            # None cuando esa persona no respondio nada ese dia: asi la linea
            # queda cortada en vez de bajar a cero y simular que atendio al
            # instante.
            tendencia_por_asesor = [
                {
                    'asesor': nombre,
                    # "Otros" en gris: no es una persona, no compite por
                    # atencion con las que si lo son.
                    'color': (COLOR_OTROS if nombre == OTROS
                              else PALETA_ASESORES[i % len(PALETA_ASESORES)]),
                    'data': [len(daily_asesor[dia].get(nombre, [])) for dia in dias],
                    'mediana_seg': [
                        _pctl(daily_asesor[dia][nombre], 50)
                        if daily_asesor[dia].get(nombre) else None
                        for dia in dias
                    ],
                }
                for i, nombre in enumerate(nombres)
            ]

        _marca('calculo')
        # Con cache de una hora: la consulta recorre todos los eventos.
        fecha_min = _fecha_minima(subdomain, conn)
        _marca('fecha_minima')
        piso_captura = _local_date_to_ts(fecha_min, tz_offset) if fecha_min else None

        # Todo el bloque de operacion —las dos listas, su comparativo y que
        # dia se esta mirando— en una sola funcion, la misma que usa
        # /pulse/snapshot. Con ?dia= el bloque entero pasa a esa fecha.
        # Las listas salen de leads_estado, que no tiene el nombre del
        # cliente; _bloque_ahora lo completa adentro.
        bloque = _bloque_ahora(subdomain, tz_offset, h_ini, h_fin, corte, piso_captura, conn,
                               asesor_ids, solo_abiertas, sql_embudo, params_embudo,
                               incluir_conv_cerradas=incluir_conv_cerradas)
        no_respondidos     = bloque['no_respondidos']
        trabajados_hoy     = bloque['trabajados_hoy']
        atendidos_solo_bot = bloque['atendidos_solo_bot']
        comparado          = bloque['comparado']
        _marca('bloque_ahora')
        cobertura = _cobertura(subdomain, desde_str, hasta_str, dias_lab, conn=conn)
        _marca('cobertura')
        tiempos['total'] = round(sum(tiempos.values()), 3)

        return jsonify({
            **({'tiempos': tiempos} if perfil else {}),
            'config': {
                'nombre':      cfg['nombre'],
                'horario_fmt': _fmt_horario_cuenta(cfg)[0],
                'dias_fmt':    _fmt_horario_cuenta(cfg)[1],
                'franjas':     franjas,
                'crm_url':     cfg.get('crm_domain') and f'https://{cfg["crm_domain"]}',
                'asesores':    _lista_asesores(subdomain, conn=conn),
                # Solo se nombra cuando hay UNO: con varios elegidos el titulo
                # tendria que enumerarlos y no cabe.
                'asesor_actual': nombre_asesor(asesor_ids[0]) if len(asesor_ids) == 1 else None,
                'asesores_elegidos': asesor_ids,
                # Vacio en las cuentas sin campo "Asesor": el dashboard usa eso
                # para no mostrar un filtro que no filtraria nada.
                'asesores_campo': _lista_asesores_campo(subdomain, conn=conn),
                # Selector anidado: el embudo es el padre y sus etapas los
                # hijos. Vacio en las cuentas sin pipeline_id todavia cargado,
                # y ahi el dashboard no muestra el filtro.
                'embudos':           lista_embudos,
                'embudos_elegidos':  embudos_sel,
                'etapas_elegidas':   etapas_sel,
                'fecha_minima': fecha_min,
                # Dias que no se pueden reconstruir: el selector no los ofrece,
                # porque el numero de esos dias seria falso.
                'dias_parciales': sorted(dias_parciales(subdomain, conn)),
                'modo':        'fuera_horario' if fuera_horario else 'laboral',
                # Para el mapa de dia y hora: que celdas son fuera de horario.
                'horario':     [h_ini, h_fin],
                'dias_laborables': sorted(dias_lab),
                # Horas de cada dia (None si no se atiende), para rayar las
                # celdas fuera de horario cuando el mapa muestra las 24 horas.
                'horario_por_dia': [list(h) if h else None for h in
                                    (_horas_del_dia(d, h_ini, h_fin, dias_lab) for d in range(7))],
                # Columnas del mapa: el horario, o las 24 horas si la cuenta
                # lo pidio ('mapa_24h', Ecoambiental 04/11).
                'horas_mapa':  [0, 24] if cfg.get('mapa_24h') else [h_ini, h_fin],
                'min_muestra_asesor': MIN_MUESTRA_ASESOR,
                # Solo para explicar una lista vacia en pantalla.
                'min_respuestas_extremos': MIN_RESPUESTAS_EXTREMOS,
                'cobertura': cobertura,
                # Que porcion de los registros mide desde el PRIMER mensaje sin
                # responder. El resto cae al ultimo mensaje del cliente y por lo
                # tanto subestima la espera: sirve para saber desde que fecha
                # los numeros son comparables.
                'medicion': {
                    'total':           len(registros_persona),
                    'con_inicio_real': con_inicio_real,
                    'pct_inicio_real': round(con_inicio_real / len(registros) * 100, 1) if registros else 0,
                    # Desde aca la respuesta sale del mensaje real y no del
                    # campo de fecha. El dashboard lo marca en la tendencia:
                    # sin la marca, el escalon de los numeros se lee como una
                    # mejora del equipo y no como un cambio de instrumento.
                    'corte_mensajes': corte,
                    'corte_fecha': (_ts_to_local(corte, tz_offset).strftime('%Y-%m-%d')
                                    if corte else None),
                    'respuestas_de_bot': len(registros) - len(registros_persona),
                },
            },
            'metricas':      _calc_metricas(registros_persona, franjas, tz_offset),
            'top_lentos':    [_fmt_row(r, tz_offset) for r in top_lentos],
            'top_rapidos':   [_fmt_row(r, tz_offset) for r in top_rapidos],
            'tendencia':     tendencia,
            'tendencia_por_asesor': tendencia_por_asesor,
            # Se calcula SIEMPRE, tambien con un responsable elegido. Antes se
            # devolvia None en ese caso y el dashboard escondia la tarjeta
            # entera: al filtrar por una persona desaparecia su mediana y su
            # p90, que es justo lo que uno quiere ver de esa persona. Con un
            # solo responsable devuelve una fila.
            'por_asesor':    [dict(a, serie=[_pctl(serie_asesor[a['asesor']][dia], 50)
                                             if serie_asesor[a['asesor']].get(dia) else None
                                             for dia in dias_serie])
                              for a in _calc_por_asesor(registros, franjas)],
            'serie_dias':    dias_serie,
            'mapa_horas':    mapa_horas,
            'mapa_clientes': mapa_clientes,
            'mensajes':      mensajes,
            # Para la tasa de conversion: clientes distintos que atendio cada
            # uno en el periodo (con el mismo nombre que la tabla).
            'convertidos':   (dict(convertidos,
                                   atendidos_por_asesor=_atendidos_por_asesor(registros),
                                   atendidos_total=len({r['lead_id'] for r in registros_persona}))
                              if convertidos else None),
            'anterior':      _resumen_anterior(registros_antes, rango_antes, franjas, tz_offset),
            'no_respondidos': no_respondidos,
            'no_respondidos_antiguos': bloque['no_respondidos_antiguos'],
            'dias_reciente': bloque['dias_reciente'],
            'trabajados_hoy': trabajados_hoy,
            # Los que solo recibieron el saludo del bot. Es el punto ciego del
            # tablero: dejan de figurar en "Sin responder" porque el ultimo
            # mensaje es nuestro, y figuraban en "Atendidos" sin que ninguna
            # persona los hubiera mirado.
            'atendidos_solo_bot': atendidos_solo_bot,
            # Mismo comparativo que en /pulse/snapshot, para que la primera
            # carga ya lo traiga y no haya que esperar al refresco.
            'comparado': comparado,
            'dia': bloque['dia'],
        })
    except Exception as e:
        print(f'❌ PULSE /data procesamiento: {e}')
        return jsonify({'error': str(e)}), 500
    finally:
        conn.close()

# ========================
# MAIN
# ========================
# El vigia arranca al cargar la app, no con la primera peticion (revision del
# 26/09): si despues de un reinicio no llega ningun webhook —justo lo que tiene
# que detectar— nadie lo despertaba. Si gunicorn cargara la app antes del
# fork, el hilo quedaria en el padre; _asegurar_vigia compara el pid y lo
# vuelve a arrancar en el proceso que atiende con la primera peticion.
# PULSE_SIN_HILOS lo apaga para scripts y pruebas que importan este modulo.
if not os.environ.get('PULSE_SIN_HILOS'):
    try:
        _asegurar_vigia()
    except RuntimeError as e:
        print(f"⚠️  No se pudo arrancar el vigia: {e}")
    try:
        _asegurar_cartera()
    except RuntimeError as e:
        print(f"⚠️  No se pudo arrancar el reporte de cartera: {e}")

if __name__ == '__main__':
    print("🚀 Servidor corriendo en puerto 5000")
    app.run(host='0.0.0.0', port=5000, debug=True)
