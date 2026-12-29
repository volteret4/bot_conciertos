#!/usr/bin/env python3
"""
Completa en segundo plano lo que falta de los artistas (MBID, país, años...).

Al añadir un artista no se espera a MusicBrainz: se guarda con lo que se sabe y
un único hilo pide el resto a mb_proxy, que puede tardar minutos en dar turno.
"""

import logging
import queue
import sqlite3
import threading
from contextlib import closing

logger = logging.getLogger(__name__)

ESPERA = 600        # s; mb_proxy contesta antes, aunque sea con un error
POR_SEMANA = 50     # artistas sin MBID que se reintentan cada lunes

_cola: "queue.Queue[tuple]" = queue.Queue()
_hilo = None
_guard = threading.Lock()


def encolar(db_path: str, artist_id: int) -> None:
    global _hilo
    _cola.put((db_path, artist_id))
    with _guard:
        if _hilo is None or not _hilo.is_alive():
            _hilo = threading.Thread(target=_trabajar, name="mb-pendientes", daemon=True)
            _hilo.start()


def encolar_sin_mbid(db_path: str) -> None:
    """Reintento semanal de los que se añadieron con MusicBrainz caído."""
    with closing(sqlite3.connect(db_path, timeout=30)) as con:
        ids = [r[0] for r in con.execute(
            "SELECT id FROM artists WHERE mbid IS NULL ORDER BY RANDOM() LIMIT ?", (POR_SEMANA,))]
    for artist_id in ids:
        encolar(db_path, artist_id)


def _trabajar() -> None:
    while True:
        db_path, artist_id = _cola.get()
        try:
            completar(db_path, artist_id)
        except Exception as e:
            logger.warning(f"No se pudo completar el artista {artist_id}: {type(e).__name__}: {e}")


def completar(db_path: str, artist_id: int) -> None:
    from apis.mb_artist_info import get_artist_from_musicbrainz, mbid_local

    with closing(sqlite3.connect(db_path, timeout=30)) as con:
        row = con.execute("SELECT name, mbid FROM artists WHERE id = ?", (artist_id,)).fetchone()
    if not row:
        return
    name, mbid = row

    if not mbid:
        found = mbid_local(name, solo_local=False, timeout=ESPERA)
        if not found or found['ambiguous']:
            return  # sin respuesta o con homónimos: mejor sin MBID que con uno equivocado
        mbid = found['mbid']
        if _asignar_mbid(db_path, artist_id, mbid) != artist_id:
            return  # ya existía con ese MBID y tiene sus datos

    data = get_artist_from_musicbrainz(mbid)
    if not data:
        return
    life = data.get('life-span') or {}
    with closing(sqlite3.connect(db_path, timeout=30)) as con, con:
        con.execute("""
            UPDATE artists SET
                country = COALESCE(?, country), artist_type = COALESCE(?, artist_type),
                disambiguation = COALESCE(?, disambiguation),
                formed_year = COALESCE(?, formed_year), ended_year = COALESCE(?, ended_year),
                total_works = COALESCE(?, total_works)
            WHERE id = ?
        """, (data.get('country'), data.get('type'), data.get('disambiguation'),
              _entero(life.get('begin')), _entero(life.get('end')),
              _entero(data.get('release-group-count'), 9), artist_id))


def _asignar_mbid(db_path: str, artist_id: int, mbid: str) -> int:
    """Pone el MBID; si otro artista ya lo tiene, le pasa los seguidores. Devuelve el id que queda."""
    with closing(sqlite3.connect(db_path, timeout=30)) as con, con:
        other = con.execute("SELECT id FROM artists WHERE mbid = ?", (mbid,)).fetchone()
        if not other:
            con.execute("UPDATE artists SET mbid = ?, musicbrainz_url = ? WHERE id = ?",
                        (mbid, f"https://musicbrainz.org/artist/{mbid}", artist_id))
            return artist_id
        con.execute("UPDATE OR IGNORE user_followed_artists SET artist_id = ? WHERE artist_id = ?",
                    (other[0], artist_id))
        con.execute("DELETE FROM user_followed_artists WHERE artist_id = ?", (artist_id,))
        con.execute("DELETE FROM artists WHERE id = ?", (artist_id,))
        return other[0]


def _entero(value, digits: int = 4):
    try:
        return int(str(value)[:digits])
    except ValueError:
        return None
