#!/usr/bin/env python3
"""
Guarda en un .txt, uno por línea, los artistas que sigues en Muspy o los que más escuchas
según ListenBrainz. Ese .txt sirve para /cargar_txt y para tools/audios_songkick.py.

    artistas_a_txt.py muspy <user id> > artistas.txt            # pide correo y contraseña
    artistas_a_txt.py listenbrainz <usuario> > artistas.txt     # hasta 1000; tarda unos minutos

Solo necesita Python. Para no escribir los datos de Muspy: variables MUSPY_USERNAME y MUSPY_PASSWORD.
"""

import base64
import getpass
import json
import os
import sys
import time
import urllib.error
import urllib.request
from urllib.parse import quote

NO_ARTISTAS = {'[unknown]', '[no artist]', 'various artists', '[various artists]'}
PAGINA = 100
INTENTOS = 4
MAXIMO = 1000   # más allá, ListenBrainz no da nada


def leer(url: str, cabeceras: dict = {}):
    peticion = urllib.request.Request(url, headers={'User-Agent': 'bot_conciertos/1.0', **cabeceras})
    with urllib.request.urlopen(peticion, timeout=30) as respuesta:
        datos = respuesta.read()
        return json.loads(datos) if datos else {}


def muspy(userid: str) -> list:
    correo = os.environ.get('MUSPY_USERNAME')
    if not correo:
        print('Correo de Muspy: ', end='', file=sys.stderr, flush=True)
        correo = sys.stdin.readline().strip()
    clave = os.environ.get('MUSPY_PASSWORD') or getpass.getpass('Contraseña de Muspy: ')
    credenciales = base64.b64encode(f'{correo}:{clave}'.encode()).decode()
    datos = leer(f'https://muspy.com/api/1/artists/{quote(userid, safe="")}',
                 {'Authorization': f'Basic {credenciales}'})
    return [a['name'] for a in datos]


def listenbrainz(usuario: str) -> list:
    """ListenBrainz guarda los 1000 más escuchados. Va lento y a ratos se corta: se reintenta."""
    nombres = []
    while True:
        url = (f'https://api.listenbrainz.org/1/stats/user/{quote(usuario, safe="")}/artists'
               f'?range=all_time&count={PAGINA}&offset={len(nombres)}')
        for intento in range(INTENTOS):
            try:
                datos = leer(url).get('payload', {})
                break
            except OSError as e:
                if getattr(e, 'code', 500) == 404 or (intento == INTENTOS - 1 and not nombres):
                    raise
                time.sleep(2 * (intento + 1))
        else:
            print('ListenBrainz ha dejado de responder: la lista está incompleta', file=sys.stderr)
            return nombres
        pagina = datos.get('artists') or []
        nombres += [a['artist_name'] for a in pagina]
        if not pagina or len(nombres) >= min(MAXIMO, datos.get('total_artist_count', 0)):
            return nombres
        print(f'{len(nombres)} leídos…', file=sys.stderr)


def main() -> int:
    fuentes = {'muspy': muspy, 'listenbrainz': listenbrainz}
    if len(sys.argv) != 3 or sys.argv[1] not in fuentes:
        print(__doc__.strip(), file=sys.stderr)
        return 2
    try:
        nombres = fuentes[sys.argv[1]](sys.argv[2])
    except urllib.error.HTTPError as e:
        motivo = {401: 'correo o contraseña incorrectos', 404: 'ese usuario no existe'}.get(e.code, f'error {e.code}')
        print(f'No se pudo leer {sys.argv[1]}: {motivo}', file=sys.stderr)
        return 1
    except OSError as e:
        print(f'No se pudo leer {sys.argv[1]}: {e}', file=sys.stderr)
        return 1
    unicos = list(dict.fromkeys(n.strip() for n in nombres if n.strip() and n.strip().lower() not in NO_ARTISTAS))
    for nombre in unicos:
        print(nombre)
    print(f'{len(unicos)} artistas', file=sys.stderr)
    return 0


if __name__ == '__main__':
    sys.exit(main())
