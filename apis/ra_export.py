"""
Lee los artistas del CSV de datos personales que se descarga de ra.co (Resident Advisor).

El archivo junta varias tablas separadas por líneas vacías, con su título encima: datos
personales, «Favourite Djs», «Favourite Labels», pedidos, entradas… Solo se mira la de
artistas; el resto (correo, IP, compras) no se devuelve ni se registra.
"""

import csv
import io
import re
from typing import List, Optional

_ARTISTAS = re.compile(r'favou?rite (djs|artists)', re.IGNORECASE)


def ra_artists(text: str) -> Optional[List[str]]:
    """Artistas seguidos en RA, sin repetir. None si el texto no es un archivo de RA."""
    lines = text.lstrip('\ufeff').splitlines()
    start = next((i for i, line in enumerate(lines) if _ARTISTAS.fullmatch(line.strip(' \t",;'))), None)
    if start is None:
        return None
    artists = {}
    for line in lines[start + 1:]:
        # Una línea vacía cierra la tabla; Excel y similares la guardan como «,,,»
        if not line.strip(' \t",;'):
            break
        # RA pone un artista por línea entre comillas; también valen varios por línea con , o ;
        outside_quotes = re.sub(r'"[^"]*"', '', line)
        delimiter = ';' if ';' in outside_quotes else ','
        for name in next(csv.reader(io.StringIO(line), delimiter=delimiter, skipinitialspace=True)):
            if name.strip():
                artists.setdefault(name.strip().casefold(), name.strip())
    return list(artists.values())
