#!/usr/bin/env python3
"""
Lleva una lista de artistas a Songkick con un móvil Android conectado por USB.

    python3 songkick_adb.py artistas.txt              # un artista por línea
    python3 songkick_adb.py artistas.txt --desde 3    # sigue por la tanda 3

    python3 songkick_adb.py --leer artistas.txt       # guarda ahí los artistas de la música del móvil

Por cada tanda de 150 artistas copia al móvil un audio mudo de cada uno, espera a que el
móvil los vea y abre Songkick. Tú importas en la app y pulsas Intro para pasar a la
siguiente. Al salir borra del móvil lo que ha copiado.

Necesita adb y la depuración por USB activada. La lista se puede crear en
https://volteret4.github.io/bot_conciertos/songkick/
"""

import argparse
import shutil
import subprocess
import sys
import tempfile
import time
from collections import Counter
from pathlib import Path

CARPETA = '/sdcard/Music/songkick_tanda'   # solo se toca esta carpeta del móvil
APP = 'com.songkick'

# 5 s de silencio: tramas MPEG-2 Layer III, 8 kb/s, 22050 Hz, mono, con el contenido a cero
SILENCIO = (b'\xff\xf3\x10\xc0' + bytes(22)) * 192


def mp3(artista: str) -> bytes:
    """Audio mudo con el artista en sus etiquetas ID3v2.3."""
    marcos = b''
    for nombre, texto in ((b'TPE1', artista), (b'TPE2', artista), (b'TALB', 'Songkick'), (b'TIT2', artista)):
        datos = b'\x01\xff\xfe' + texto.encode('utf-16-le')
        marcos += nombre + len(datos).to_bytes(4, 'big') + b'\0\0' + datos
    n = len(marcos)
    return b'ID3\x03\0\0' + bytes(n >> k & 127 for k in (21, 14, 7, 0)) + marcos + SILENCIO


def adb(*orden: str, comprobar: bool = True) -> str:
    r = subprocess.run(['adb', *orden], capture_output=True, text=True, encoding='utf-8', errors='replace')
    if comprobar and r.returncode:
        sys.exit(f'adb ha fallado: {(r.stderr or r.stdout).strip()}')
    return r.stdout


def comprobar_movil(con_songkick: bool = True) -> None:
    if not shutil.which('adb'):
        sys.exit('No encuentro adb. Instálalo y vuelve a probar.')
    moviles = [linea.split() for linea in adb('devices').splitlines()[1:] if linea.strip()]
    if not moviles:
        sys.exit('No veo ningún móvil. Conéctalo por USB y activa la depuración por USB.')
    if len(moviles) > 1:
        sys.exit('Hay más de un móvil conectado. Deja solo uno.')
    if moviles[0][1] != 'device':
        sys.exit('El móvil no ha dado permiso. Acepta el aviso que sale en su pantalla y repite.')
    if con_songkick and APP not in adb('shell', f'pm list packages {APP}', comprobar=False):
        sys.exit('El móvil no tiene instalada la app de Songkick.')


def reindexar() -> None:
    adb('shell', 'content call --uri content://media --method scan_volume --arg external_primary', comprobar=False)


def visibles() -> int:
    """Audios de la tanda que ya ven las apps del móvil."""
    filas = adb('shell', 'content query --uri content://media/external/audio/media --projection _id '
                         '--where "album=\'Songkick\'"', comprobar=False)
    return sum(linea.startswith('Row') for linea in filas.splitlines())


def leer_musica() -> list:
    """Artistas de la música del móvil, con más canciones primero, según el índice de Android."""
    filas = adb('shell', 'content query --uri content://media/external/audio/media --projection artist '
                         '--where "is_music=1"')
    nombres = (fila.split(' artist=', 1)[1].strip() for fila in filas.splitlines()
               if fila.startswith('Row:') and ' artist=' in fila)
    descartar = {'', 'NULL', '<unknown>', 'various artists', 'various'}
    return [n for n, _ in Counter(n for n in nombres if n not in descartar and n.lower() not in descartar).most_common()]


def limpiar(comprobar: bool = True) -> None:
    adb('shell', f'rm -rf {CARPETA}', comprobar=comprobar)


def copiar(artistas: list) -> None:
    limpiar()
    with tempfile.TemporaryDirectory() as temporal:
        origen = Path(temporal) / 'tanda'
        origen.mkdir()
        for i, artista in enumerate(artistas, 1):
            (origen / f'{i:03d}.mp3').write_bytes(mp3(artista))
        adb('push', str(origen), CARPETA)
    reindexar()
    for _ in range(20):
        if visibles() == len(artistas):
            return
        time.sleep(1)
    print('  Aviso: puede que el móvil aún no vea todos. Si faltan, espera un poco antes de importar.')


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('lista', type=Path, help='archivo de texto con un artista por línea')
    parser.add_argument('--desde', type=int, default=1, metavar='N', help='tanda por la que empezar')
    parser.add_argument('--tanda', type=int, default=150, metavar='N', help='artistas por tanda (150)')
    parser.add_argument('--leer', action='store_true', help='crear la lista con los artistas de la música del móvil')
    args = parser.parse_args()
    if args.leer:
        if args.lista.exists():
            sys.exit(f'{args.lista} ya existe. Elige otro nombre.')
        comprobar_movil(con_songkick=False)
        artistas = leer_musica()
        if not artistas:
            sys.exit('El móvil no tiene música guardada con el nombre del artista.')
        args.lista.write_text('\n'.join(artistas) + '\n', encoding='utf-8')
        print(f'{len(artistas)} artistas guardados en {args.lista}')
        return
    try:
        lineas = args.lista.read_text(encoding='utf-8-sig').splitlines()
    except (OSError, UnicodeDecodeError) as e:
        sys.exit(f'No puedo leer {args.lista}: {e}')
    artistas = list(dict.fromkeys(a.strip() for a in lineas if a.strip()))
    if not artistas or args.tanda < 1:
        sys.exit('No hay artistas que importar.')
    tandas = [artistas[i:i + args.tanda] for i in range(0, len(artistas), args.tanda)]
    if not 1 <= args.desde <= len(tandas):
        sys.exit(f'Solo hay {len(tandas)} tandas.')

    comprobar_movil()
    print(f'{len(artistas)} artistas en {len(tandas)} tandas.')
    n = args.desde
    try:
        while n <= len(tandas):
            print(f'\nTanda {n} de {len(tandas)}: {tandas[n - 1][0]} … {tandas[n - 1][-1]}')
            copiar(tandas[n - 1])
            adb('shell', f'monkey -p {APP} -c android.intent.category.LAUNCHER 1', comprobar=False)
            print('  Lista. Importa ahora tus artistas en la app de Songkick.')
            if input('  Al terminar, pulsa Intro para seguir (o escribe q para salir): ').strip().lower() == 'q':
                break
            n += 1
    except (KeyboardInterrupt, EOFError):
        print()
    finally:
        limpiar(comprobar=False)
        reindexar()
        if 'device' in adb('get-state', comprobar=False):
            print('Audios borrados del móvil.')
        else:
            print(f'El móvil no responde. Borra a mano la carpeta {CARPETA}.')
        if n <= len(tandas):
            orden = f'python3 {Path(sys.argv[0]).name} "{args.lista}" --desde {n}'
            print(f'Para seguir por esta tanda: {orden}' + (f' --tanda {args.tanda}' if args.tanda != 150 else ''))
    if n > len(tandas):
        print('Hecho. Ya puedes desactivar la depuración por USB.')


if __name__ == '__main__':
    main()
