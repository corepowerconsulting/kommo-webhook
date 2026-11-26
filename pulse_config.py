from paleta import FRANJAS

# Los user_id de Kommo son unicos entre cuentas, no por cuenta: de los 13 ids
# vistos en los 4 subdominios, el unico que se repite es 6767570, y se repite
# porque es realmente la misma persona (el soporte de la consultora, que tiene
# usuario en el CRM de cada cliente). Por eso un solo diccionario plano alcanza
# y no hace falta anidar por subdominio.
#
# Agrupados por cuenta solo para que se lea; la busqueda es por id.
# Si un asesor no esta aca, el dashboard muestra 'Usuario <id>' al cliente.
# Bajados de la API con scripts/bajar_embudos.py el 2026-08-24, no escritos a
# mano: la lista tenia 21 nombres y le faltaban tres que SI mandan mensajes
# (Oliric Lizondro, Margaret E. Ricart, Yealkis Soto), que salian en el
# dashboard como "Usuario 15684248".
#
# Se conservan los usuarios INACTIVOS y los que ya no estan en la API. Los
# datos historicos siguen refiriendolos, y sin el nombre esas filas quedarian
# con un numero. En Camara China eso importa especialmente: casi todos los
# asesores con nombre propio estan inactivos y trabajan bajo el usuario
# compartido "Ventas".
ASESORES = {
    # Core Power Consulting (soporte: tiene usuario en las 6 cuentas)
    6767570:  'Soporte Core Power Consulting',
    6453065:  'Luis Marroquín',
    11579748: 'Giulliana Vera',
    15541872: 'Ana Miriam Morán',
    # Segundo usuario de la misma persona, de antes. Los datos viejos lo
    # referencian, asi que se conservan los dos ids.
    6550475:  'Ana Miriam Morán',
    11606140: 'Jonathan Urbina',
    9601187:  'Maria Fernanda Morillo',
    6731147:  'Luis',

    # Autonica
    15080019: 'Auto Nica',
    15081799: 'Citas 1',
    15093487: 'Citas 2',
    15093495: 'Citas 3',

    # TuCoyTico
    13478031: 'Ventas Tuco & Tico',
    # La API lo devuelve escapado para HTML ("Tuco&amp;Tico"); aca va limpio.
    13467643: 'Tuco & Tico',

    # Lizondro Homes
    11447079: 'Oliric Lizondro',

    # Camara de Comercio China Ecuador (gruporegalado)
    10914216: 'Ventas',
    14483404: 'Ventas 2',
    14483200: 'Ventas 3',
    9750963:  'Marketing',
    15309624: 'Marketing ADS',
    15308260: 'Marketing Campañas',
    9750975:  'Administrador',
    10166363: 'Pablo Regalado',
    9442311:  'Jorge Regalado',
    9750987:  'Darío Regalado',
    9750991:  'Daniel Benítez',
    9914268:  'Karina Vivas',
    9780683:  'Sami Cachiguango',
    9780687:  'Liliana Pachacama',
    10090311: 'Lizeth Belén Villarroel Naranjo',
    9774003:  'Margarita Carpio',
    9773999:  'Marly Moran',
    9773995:  'Nicolas Vacacela',
    9780707:  'Carlos Castro',
    10722348: 'Cecilia Noboa',
    9407311:  'Información Grupo Regalado',
    9655271:  'Camara de Comercio Ecuador Shanghai',
    9751875:  '◈ Alibox ◈',

    # Ventas Directas
    15684248: 'Margaret E. Ricart',
    15694620: 'Yealkis Soto',
    9482679:  'Sebastian Millan',
    9494503:  'Paul Adams',
    9562043:  'Johan Manrique',
    10152363: 'Peterson',
    # Ya no estan en la API —los borraron de Kommo— pero los datos viejos
    # todavia los referencian.
    13127364: 'Maria Ventura',
    13127368: 'Mayte Jimenez',
    13902356: 'Freddy Hernandez',

    # Ecoambiental Group (alta del 28/09/2026, bajados con bajar_asesores.py).
    # Luis Marroquin y el soporte ya estan arriba: mismo usuario en todas.
    15660891: 'ECOAMBIENTAL SISTEMAS',
    15822787: 'Asesor Ecoambiental',
    15883691: 'Asesor ACM',
    15883699: 'Asesor Geplane',
    15883703: 'Asesor Ghamec',
    15883707: 'Asesor Agroambiental',
    15870195: 'Ecoambiental',   # inactivo en Kommo; se conserva por los datos viejos

    # World Importados PY (alta del 28/09/2026, bajados con bajar_asesores.py).
    15838635: 'World Importados',
    15838771: 'Leticia Garay',
    15871775: 'Federico',
    15871787: 'Juan Pablo',

    # Corromaduro (alta del 27/10/2026, bajados de /api/v4/users). Los CAP son
    # usuarios compartidos de sucursal: se muestran tal cual los nombra Kommo.
    8488643:  'Kathia Jou',
    8488664:  'Marietha Rodriguez',
    9573508:  'Merijem Moreno',
    12991456: 'Supervisor CAP',
    13805116: 'Joisy Muñoz',
    13900668: 'Villa Lucre',
    15369727: 'CAP 2',
    15369811: 'CAP 4',
    15369823: 'CAP 5',
    15369999: 'CAP 8',
    15870095: 'Gretel Ureña',   # inactiva en Kommo; se conserva por si aparece en datos viejos

    # Marchancosa (alta del 26/11/2026, bajados de /api/v4/users). Un solo
    # asesor: Luis Marroquin (inactivo) y el soporte ya estan arriba.
    12630051: 'Daniel Villanueva Herrero',
}

# Remitentes AUTOMATICOS: mensajes salientes que no los escribio una persona.
#
# Con los mensajes salientes capturados, cada respuesta trae el nombre de quien
# la mando. Estos tres son bots, y se sabe por el tiempo que tardan: en
# tucoytico el Salesbot responde con una MEDIANA de 4 segundos, Instagram 4 y
# Facebook 5. Ninguna persona contesta asi.
#
# No se usa author][user_id] = 0 para decidirlo, aunque seria mas comodo: el
# asesor que contesta desde la app de WhatsApp tambien llega con user_id 0 y
# nombre 'WhatsApp Business', y su mediana es de 15 minutos con un p90 de 37
# horas. Filtrar por user_id descartaria 538 respuestas humanas en tucoytico.
#
# Para que sirve: estos aparecen en el ranking como una fila propia —para poder
# ver cuanto responde el bot y a cuantos— pero NO entran en el numero grande ni
# en la distribucion, porque si entraran la mediana de tucoytico caeria de
# 1h 01m a 3m 38s y diria que atendemos en tres minutos, que es falso: el
# cliente sigue esperando a una persona.
#
# Si aparece un bot nuevo se agrega aca. La pista es siempre la misma: una
# mediana de segundos.
REMITENTES_AUTOMATICOS = {
    'Salesbot', 'Instagram', 'Facebook',
    # Nuestro propio bot de soporte, instalado en las cuentas de los clientes.
    # Contesta con mediana de 42 segundos y p90 de 71: nadie humano responde el
    # 90% de los mensajes en menos de 72 segundos. En Camara China eran 2.402
    # de los 6.019 turnos que contabamos como humanos —el 40%— y hundian la
    # mediana de la cuenta de unos 10 minutos a 1m 22s.
    #
    # Un solo user_id (6767570) y un solo nombre exacto en las cinco cuentas de
    # clientes donde aparece. En la cuenta de Core Power NO va: ahi ese nombre
    # es el equipo de verdad, y por eso esa cuenta lo saca abajo.
    'Soporte Core Power Consulting',
}

# tz_offset: la diferencia con UTC de la ciudad donde atiende cada cuenta. Se
# usa para dos cosas: mostrar las horas y decidir si un mensaje entro dentro
# del horario laboral. Si esta mal, las horas del dashboard no coinciden con
# las que muestra Kommo y ademas se computan mal las esperas, porque un
# mensaje de las 17:50 se toma como de las 18:50 y el reloj no arranca hasta
# el dia siguiente.
#
# Ninguno de estos paises usa horario de verano, asi que el numero es fijo:
#   El Salvador -6   ·   Panama -5   ·   Ecuador -5   ·   Peru -5   ·   Rep. Dominicana -4
#   Paraguay -3 (fijo desde oct/2024; antes cambiaba de hora)
PULSE_CONFIG = {
    'corepowerconsulting': {
        'nombre': 'Core Power Consulting',
        'crm_domain': 'corepowerconsulting.kommo.com',
        'campos': {'cliente': 'F Ult msj cliente', 'asesor': 'F ult msj asesor'},
        # San Salvador. Estaba en -5 y el dashboard mostraba todo una hora
        # adelantado respecto de Kommo; lo detecto Juan comparando un mensaje.
        'tz_offset': -6,
        # Confirmado con Juan: atienden de verdad de 5 de la mañana a 6 de la
        # tarde. No es una compensacion de la zona horaria que estaba mal.
        'horario': (5, 18),
        # La cuenta propia. Aca "Soporte Core Power Consulting" son personas
        # —el equipo— y no el bot que corre en las cuentas de los clientes, asi
        # que se saca de la lista global. Es el mismo nombre y el mismo user_id
        # en las dos situaciones: lo que cambia es de que lado del mostrador
        # esta, y eso el payload no lo dice.
        'remitentes_automaticos': REMITENTES_AUTOMATICOS - {'Soporte Core Power Consulting'},
        'dias_laborables': [0, 1, 2, 3, 4],
        'franjas': [
            {'label': '0 – 5 min',   'max_seg': 300,  'color': FRANJAS[0], 'tag': 'Ideal'},
            {'label': '5 – 15 min',  'max_seg': 900,  'color': FRANJAS[1], 'tag': 'Bueno'},
            {'label': '15 – 30 min', 'max_seg': 1800, 'color': FRANJAS[2], 'tag': 'Regular'},
            {'label': '+30 min',     'max_seg': None,  'color': FRANJAS[3], 'tag': 'Crítico'},
        ]
    },
    'autonica': {
        'nombre': 'Autonica',
        'crm_domain': 'autonica.kommo.com',
        'campos': {'cliente': 'F ult msj cliente seg', 'asesor': 'F ult msj asesor'},
        # San Salvador, igual que Core Power. Estaba en -5.
        'tz_offset': -6,
        'horario': (8, 18),
        'dias_laborables': [0, 1, 2, 3, 4, 5],
        'franjas': [
            {'label': '0 – 5 min',   'max_seg': 300,  'color': FRANJAS[0], 'tag': 'Ideal'},
            {'label': '5 – 15 min',  'max_seg': 900,  'color': FRANJAS[1], 'tag': 'Bueno'},
            {'label': '15 – 30 min', 'max_seg': 1800, 'color': FRANJAS[2], 'tag': 'Regular'},
            {'label': '+30 min',     'max_seg': None,  'color': FRANJAS[3], 'tag': 'Crítico'},
        ]
    },
    'tucoytico': {
        'nombre': 'TuCoyTico',
        'crm_domain': 'tucoytico.kommo.com',
        'campos': {'cliente': 'F ult msj cliente', 'asesor': 'F ult msj asesor'},
        # San Salvador. Era la unica de las tres de El Salvador que ya estaba
        # bien; las otras dos estaban en -5.
        'tz_offset': -6,
        'horario': (8, 18),
        'dias_laborables': [0, 1, 2, 3, 4, 5],
        'franjas': [
            {'label': '0 – 5 min',   'max_seg': 300,  'color': FRANJAS[0], 'tag': 'Ideal'},
            {'label': '5 – 15 min',  'max_seg': 900,  'color': FRANJAS[1], 'tag': 'Bueno'},
            {'label': '15 – 30 min', 'max_seg': 1800, 'color': FRANJAS[2], 'tag': 'Regular'},
            {'label': '+30 min',     'max_seg': None,  'color': FRANJAS[3], 'tag': 'Crítico'},
        ]
    },
    'ventasdirectas': {
        'nombre': 'Ventas Directas',
        'crm_domain': 'ventasdirectas.kommo.com',
        'campos': {'cliente': 'F utl msj cliente', 'asesor': 'F utl msj Asesor'},
        # Santo Domingo. Estaba en -5, o sea una hora ATRASADO — al reves que
        # las dos de El Salvador, que estaban adelantadas.
        'tz_offset': -4,
        'horario': (8, 18),
        'dias_laborables': [0, 1, 2, 3, 4],
        'franjas': [
            {'label': '0 – 5 min',   'max_seg': 300,  'color': FRANJAS[0], 'tag': 'Ideal'},
            {'label': '5 – 15 min',  'max_seg': 900,  'color': FRANJAS[1], 'tag': 'Bueno'},
            {'label': '15 – 30 min', 'max_seg': 1800, 'color': FRANJAS[2], 'tag': 'Regular'},
            {'label': '+30 min',     'max_seg': None,  'color': FRANJAS[3], 'tag': 'Crítico'},
        ]
    },

    # ------------------------------------------------------------------
    # Cuentas nuevas (alta 29/07/2026). Ecuador = UTC-5, sin horario de verano.
    #
    # PENDIENTE en las dos: los nombres de 'campos' son los que se usan por
    # defecto, todavia NO verificados contra los payloads reales. Cada cuenta de
    # Kommo nombra distinto esos campos y un nombre equivocado no da error: el
    # dashboard queda en cero y nada lo indica. Confirmar con
    # /health/alta?subdomain=<cuenta> en cuanto lleguen eventos, y con
    # /health/campos, que reporta ok:false si no los encuentra.
    #
    # El horario 8-18 Lun-Vie es el mas comun entre las otras cuentas, tomado
    # como punto de partida. Hay que confirmarlo con el cliente porque define
    # que horas se descuentan del tiempo de respuesta.
    # ------------------------------------------------------------------
    'gruporegalado': {
        'nombre': 'Cámara de Comercio China Ecuador',
        'crm_domain': 'gruporegalado.kommo.com',
        # 'cliente' CONFIRMADO: aparece con valor en 19 de 19 eventos revisados.
        # 'asesor' se llama distinto que en las otras cuentas. No lo vimos aun en
        # ningun payload (la cuenta lleva minutos conectada), pero el log de
        # Kommo lo muestra explicito:
        #   SalesBot (BOTFULTMSJASESOR)
        #   The value of the field «F ult msj enviado» is set to «28.07.2026 18:38»
        # La comparacion es exacta y sensible a mayusculas, asi que si el nombre
        # real difiere en una letra esto no mide nada y no avisa. Confirmar con
        # /health/campos, que reporta ok:false mientras no lo encuentre.
        'campos': {'cliente': 'F Ult msj cliente', 'asesor': 'F ult msj enviado'},
        # Quien atendio DE VERDAD. Esta cuenta comparte el usuario "Ventas"
        # entre Marilyn, Denise y otros, asi que el responsible_user_id de
        # Kommo no distingue a nadie: todo el trabajo de tres personas aparece
        # bajo un solo nombre.
        #
        # Este campo custom si trae la persona. Medido sobre 50 lead_update:
        # 26 lo traen con valor, con 7 nombres distintos (Ivis Anchundia,
        # Gisela Alvarez, Karina Vivas, Damaris Ñacato, Jhonny Lopez, Daniel
        # Benitez, Sami Cachiguango). Los que no lo traen caen al responsable,
        # como antes.
        #
        # Es un campo de TEXTO: el valor esta en [values][0][value], no en
        # [values][0] como los de fecha.
        #
        # Se llama 'campo_quien_atendio' y no 'campo_asesor' a proposito: justo
        # arriba, campos['asesor'] es la FECHA del ultimo mensaje del asesor.
        # Dos claves con la palabra "asesor" que significan cosas distintas se
        # confunden sola.
        'campo_quien_atendio': 'Asesor',
        # Ecuador. Verificado, no hace falta cambiarlo.
        'tz_offset': -5,
        'horario': (8, 18),
        'dias_laborables': [0, 1, 2, 3, 4],
        'franjas': [
            {'label': '0 – 5 min',   'max_seg': 300,  'color': FRANJAS[0], 'tag': 'Ideal'},
            {'label': '5 – 15 min',  'max_seg': 900,  'color': FRANJAS[1], 'tag': 'Bueno'},
            {'label': '15 – 30 min', 'max_seg': 1800, 'color': FRANJAS[2], 'tag': 'Regular'},
            {'label': '+30 min',     'max_seg': None,  'color': FRANJAS[3], 'tag': 'Crítico'},
        ]
    },
    'lizondrohomes': {
        'nombre': 'Lizandro Homes',
        'crm_domain': 'lizondrohomes.kommo.com',
        # Los dos CONFIRMADOS contra payloads reales. 'cliente' va con u
        # minuscula: se habia configurado 'F Ult msj cliente' y por esa unica
        # letra la cuenta media cero, sin ningun error. La comparacion de
        # get_custom_field es exacta.
        'campos': {'cliente': 'F ult msj cliente', 'asesor': 'F ult msj asesor'},
        # Quien atendio (Juan, 01/10/2026), igual que 'Asesor' en Camara China:
        # gana sobre el usuario que mando el mensaje y sobre el responsable.
        # Va con c MINUSCULA, tal como llega en los payloads (verificado en
        # /health/alta: 286 de 300 eventos lo traen). Con mayuscula no se
        # leeria nunca y no daria ningun error.
        'campo_quien_atendio': 'Ejecutivo comercial',
        # Panama, que tambien es -5. Verificado, no hace falta cambiarlo.
        'tz_offset': -5,
        'horario': (8, 18),
        'dias_laborables': [0, 1, 2, 3, 4],
        'franjas': [
            {'label': '0 – 5 min',   'max_seg': 300,  'color': FRANJAS[0], 'tag': 'Ideal'},
            {'label': '5 – 15 min',  'max_seg': 900,  'color': FRANJAS[1], 'tag': 'Bueno'},
            {'label': '15 – 30 min', 'max_seg': 1800, 'color': FRANJAS[2], 'tag': 'Regular'},
            {'label': '+30 min',     'max_seg': None,  'color': FRANJAS[3], 'tag': 'Crítico'},
        ]
    },
    # Alta del 28/09/2026. Lima, Peru: -5 fijo, sin horario de verano.
    # Franjas por defecto, a pedido de Juan.
    'ecoambientalgroup': {
        'nombre': 'Ecoambiental Group',
        'crm_domain': 'ecoambientalgroup.kommo.com',
        # 'F ult msj cliente' confirmado en los primeros payloads (/health/alta,
        # 28/09). El del asesor todavia no llego —nadie habia respondido— y va
        # el nombre estandar: verificarlo con la primera respuesta.
        'campos': {'cliente': 'F ult msj cliente', 'asesor': 'F ult msj asesor'},
        'tz_offset': -5,
        # Pedido de Luis (04/11): Lun a Vie de 9 a 19, Sab y Dom de 9 a 12.
        'horario': (9, 19),
        'dias_laborables': [0, 1, 2, 3, 4, 5, 6],
        'horario_por_dia': {5: (9, 12), 6: (9, 12)},
        # El mapa de dia y hora con las 24 horas, no solo las del horario.
        'mapa_24h': True,
        'franjas': [
            {'label': '0 – 5 min',   'max_seg': 300,  'color': FRANJAS[0], 'tag': 'Ideal'},
            {'label': '5 – 15 min',  'max_seg': 900,  'color': FRANJAS[1], 'tag': 'Bueno'},
            {'label': '15 – 30 min', 'max_seg': 1800, 'color': FRANJAS[2], 'tag': 'Regular'},
            {'label': '+30 min',     'max_seg': None,  'color': FRANJAS[3], 'tag': 'Crítico'},
        ]
    },
    # Alta del 28/09/2026. Todo por defecto salvo la zona: Paraguay usa -3
    # FIJO desde octubre de 2024, cuando elimino el cambio de horario. Si el
    # pais volviera a cambiar la hora, esto hay que tocarlo a mano.
    'worldimportadospy': {
        'nombre': 'World Importados',
        'crm_domain': 'worldimportadospy.kommo.com',
        # Nombres estandar. Al alta todavia no habia llegado ningun evento:
        # verificarlos en /health/alta?subdomain=worldimportadospy con los
        # primeros payloads. Un nombre mal escrito no da error, mide cero.
        'campos': {'cliente': 'F ult msj cliente', 'asesor': 'F ult msj asesor'},
        'tz_offset': -3,
        'horario': (8, 18),
        'dias_laborables': [0, 1, 2, 3, 4],
        'franjas': [
            {'label': '0 – 5 min',   'max_seg': 300,  'color': FRANJAS[0], 'tag': 'Ideal'},
            {'label': '5 – 15 min',  'max_seg': 900,  'color': FRANJAS[1], 'tag': 'Bueno'},
            {'label': '15 – 30 min', 'max_seg': 1800, 'color': FRANJAS[2], 'tag': 'Regular'},
            {'label': '+30 min',     'max_seg': None,  'color': FRANJAS[3], 'tag': 'Crítico'},
        ]
    },
    # Alta del 27/10/2026. Panama: -5 fijo, sin horario de verano (la cuenta
    # dice America/Panama). Horario, dias y franjas por defecto: CONFIRMAR con
    # Juan el horario real de atencion de Corromaduro.
    'corromadurosocialmedia': {
        'nombre': 'Corromaduro',
        'crm_domain': 'corromadurosocialmedia.kommo.com',
        # Metodo viejo, solo por compatibilidad: Pulse mide con los mensajes.
        'campos': {'cliente': 'F ult msj cliente', 'asesor': 'F ult msj asesor'},
        'tz_offset': -5,
        'horario': (8, 18),
        'dias_laborables': [0, 1, 2, 3, 4],
        'franjas': [
            {'label': '0 – 5 min',   'max_seg': 300,  'color': FRANJAS[0], 'tag': 'Ideal'},
            {'label': '5 – 15 min',  'max_seg': 900,  'color': FRANJAS[1], 'tag': 'Bueno'},
            {'label': '15 – 30 min', 'max_seg': 1800, 'color': FRANJAS[2], 'tag': 'Regular'},
            {'label': '+30 min',     'max_seg': None,  'color': FRANJAS[3], 'tag': 'Crítico'},
        ]
    },
    # Alta del 26/11/2026. Espana: la cuenta dice Europe/Madrid, +1 en
    # invierno. PRIMERA cuenta con horario de verano: el 28/03/2027 pasa a +2
    # y el 31/10/2027 vuelve a +1, y tz_offset es fijo, asi que hay que
    # cambiarlo a mano en esas fechas. Horario, dias y franjas por defecto:
    # CONFIRMAR con Juan el horario real (Daniel contesta sobre todo de 14 a 16
    # y de 20 a 22, hora de Madrid).
    'marchancosa': {
        'nombre': 'Marchancosa',
        'crm_domain': 'marchancosa.kommo.com',
        # Metodo viejo, solo por compatibilidad: Pulse mide con los mensajes.
        'campos': {'cliente': 'F ult msj cliente', 'asesor': 'F ult msj asesor'},
        'tz_offset': 1,
        'horario': (8, 18),
        'dias_laborables': [0, 1, 2, 3, 4],
        'franjas': [
            {'label': '0 – 5 min',   'max_seg': 300,  'color': FRANJAS[0], 'tag': 'Ideal'},
            {'label': '5 – 15 min',  'max_seg': 900,  'color': FRANJAS[1], 'tag': 'Bueno'},
            {'label': '15 – 30 min', 'max_seg': 1800, 'color': FRANJAS[2], 'tag': 'Regular'},
            {'label': '+30 min',     'max_seg': None,  'color': FRANJAS[3], 'tag': 'Crítico'},
        ]
    },
}


# --- Conversiones por cuenta (16/10/2026) ------------------------------------
# Que cuenta como "convertido" en el tablero. Se mide por ETAPA del embudo, no
# por campos de fecha de Kommo: los cambios de etapa ya llegan por el webhook y
# no dependen de que una automatizacion este bien. Un lead convierte la primera
# vez que se lo VE pasar a una de estas etapas desde otra que no lo es; si ya
# estaba ahi cuando lo conocimos, no se cuenta (no sabemos cuando convirtio).
# Cada etapa va como "pipeline_id:status_id" (Kommo repite 142 y 143 en todos
# los embudos). Las listas incluyen las etapas POSTERIORES a la conversion,
# porque un lead puede saltarse pasos. Propuesta de Claude pendiente de que la
# confirmen Juan y Luis; cambiarla es solo editar esta lista.
# Reporte de cartera (/cartera, 02/11): por asesor, cuantas companias y
# cuantos leads abiertos tiene. NO depende del webhook: lee el estado actual
# de la cuenta por la API de Kommo cada 15 minutos.
#   embudo_inicial  el que arranca seleccionado (las cotizaciones reales).
#   campo_tipo      id del campo de lead con el "tipo de negocio". None
#                   mientras el cliente no lo defina: la columna y el filtro
#                   no se muestran.
CARTERA = {
    'celltechventascorp': {
        'nombre': 'Celltech',
        'embudo_inicial': 14369243,   # OPORTUNIDADES
        'campo_tipo': 482540,         # "Registro nuevo lead": lineas nuevas, portabilidades, renovaciones, fibra optica
    },
}

CONVERSIONES = {
    # VENTAS
    'lizondrohomes': [
        {'nombre': 'Reuniones', 'etapas': ['8969355:69982707', '8969355:70022071', '8969355:70794607', '8969355:73074263', '8969355:70452851', '8969355:142']},
        {'nombre': 'Ventas', 'etapas': ['8969355:142']},
    ],
    # VENTAS
    'corepowerconsulting': [
        {'nombre': 'Reuniones', 'etapas': ['3688433:57697879', '3688433:36374159', '3688433:58368555', '3688433:142']},
        {'nombre': 'Ventas', 'etapas': ['3688433:142']},
    ],
    # Embudo de ventas
    'autonica': [
        {'nombre': 'Citas', 'etapas': ['13502959:142']},
    ],
    # los 5 embudos (son iguales)
    'ecoambientalgroup': [
        {'nombre': 'Matriculados', 'etapas': ['14498871:112009443', '14498871:112009447', '14498871:142', '14478067:111830383', '14478067:112008435', '14478067:142', '14498875:111988767', '14498875:112009507', '14498875:142', '14498879:112009731', '14498879:112009735', '14498879:142', '14498883:111988799', '14498883:112009975', '14498883:142']},
        {'nombre': 'Certificados', 'etapas': ['14498871:142', '14478067:142', '14498875:142', '14498879:142', '14498883:142']},
    ],
    # MARKETING
    'worldimportadospy': [
        {'nombre': 'Cotizaciones', 'etapas': ['14439567:111534899', '14439567:111534903', '14439567:111534907', '14439567:111534911', '14439567:142']},
        {'nombre': 'Pedidos', 'etapas': ['14439567:111534903', '14439567:111534907', '14439567:111534911', '14439567:142']},
    ],
    # VENTAS
    'ventasdirectas': [
        {'nombre': 'Cotizados', 'etapas': ['14030632:108417204', '14030632:108966512', '14030632:108976184', '14030632:108562788', '14030632:108417208', '14030632:110303012', '14030632:142']},
        {'nombre': 'Ventas', 'etapas': ['14030632:142']},
    ],
    # VENTAS
    'gruporegalado': [
        {'nombre': 'Liquidados', 'etapas': ['7008155:58964555', '7008155:58474135', '7008155:58474143', '7008155:73578024', '7008155:142']},
        {'nombre': 'Ventas', 'etapas': ['7008155:73578024', '7008155:142']},
    ],
}
