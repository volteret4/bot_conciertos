#!/usr/bin/env python3
"""
Crea un MP3 mudo por artista, con su nombre en la etiqueta, para que la app de
Songkick los importe como si fueran la música guardada en el móvil.

    audios_songkick.py <carpeta> < artistas.txt     # un artista por línea

Los reparte en subcarpetas de 150 (01, 02...): Songkick solo mira unos pocos artistas en
cada importación. Pon primero en la lista los que más te importen.

Necesita ffmpeg.
"""

import re
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

SEGUNDOS = 5
TANDA = 150


def crear(carpeta: Path, numero: int, artista: str) -> None:
    carpeta = carpeta / f'{(numero - 1) // TANDA + 1:02d}'
    carpeta.mkdir(exist_ok=True)
    nombre = re.sub(r'[\\/:*?"<>|\x00-\x1f]', '_', artista).strip(' .')[:100]
    subprocess.run(
        ['ffmpeg', '-v', 'error', '-nostdin', '-y', '-f', 'lavfi', '-i', 'anullsrc=r=22050:cl=mono',
         '-t', str(SEGUNDOS), '-c:a', 'libmp3lame', '-b:a', '8k', '-id3v2_version', '3',
         '-metadata', f'artist={artista}', '-metadata', f'album_artist={artista}',
         '-metadata', 'album=Songkick', '-metadata', f'title={artista}',
         str(carpeta / f'{numero:04d} {nombre}.mp3')], check=True)


def main() -> None:
    if len(sys.argv) != 2:
        sys.exit(__doc__)
    carpeta = Path(sys.argv[1])
    carpeta.mkdir(parents=True, exist_ok=True)
    artistas = list(dict.fromkeys(a.strip() for a in sys.stdin if a.strip()))
    with ThreadPoolExecutor(4) as pool:
        list(pool.map(lambda par: crear(carpeta, *par), enumerate(artistas, 1)))
    print(f'{len(artistas)} audios en {-(-len(artistas) // TANDA)} tandas, en {carpeta}')


if __name__ == '__main__':
    main()
