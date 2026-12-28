#!/usr/bin/env python3
"""
Hora local de cada usuario: la del país que ha elegido (sin país, la de España).
"""

from datetime import datetime, time, timedelta, timezone
from functools import lru_cache
from importlib import resources
from typing import Dict, Optional
from zoneinfo import ZoneInfo

POR_DEFECTO = 'Europe/Madrid'

# Países con varias zonas en los que la primera de la lista no es la más poblada
PRINCIPALES = {
    'AU': 'Australia/Sydney', 'BR': 'America/Sao_Paulo', 'CA': 'America/Toronto', 'RU': 'Europe/Moscow',
    'ID': 'Asia/Jakarta', 'KZ': 'Asia/Almaty', 'CD': 'Africa/Kinshasa', 'MN': 'Asia/Ulaanbaatar',
    'UA': 'Europe/Kyiv', 'US': 'America/New_York', 'MX': 'America/Mexico_City', 'NZ': 'Pacific/Auckland',
}


@lru_cache(maxsize=1)
def _zonas() -> Dict[str, str]:
    """País → primera zona de zone.tab (del paquete tzdata)."""
    zonas: Dict[str, str] = {}
    texto = resources.files('tzdata').joinpath('zoneinfo/zone.tab').read_text(encoding='utf-8')
    for linea in texto.splitlines():
        if linea and not linea.startswith('#'):
            pais, _, zona = linea.split('\t')[:3]
            zonas.setdefault(pais, zona)
    return {**zonas, **PRINCIPALES}


def zona(pais: Optional[str]) -> ZoneInfo:
    codigo = (pais or '').strip().upper()
    return ZoneInfo(_zonas().get({'UK': 'GB'}.get(codigo, codigo), POR_DEFECTO))


def parse_hora(texto: str) -> Optional[str]:
    """«9:00» → «09:00»; None si no es una hora."""
    try:
        return datetime.strptime(texto.strip(), '%H:%M').strftime('%H:%M')
    except ValueError:
        return None


def toca(desde: datetime, hasta: datetime, tz: ZoneInfo, hora: str,
         dia: Optional[int] = None, antes: timedelta = timedelta(0)) -> bool:
    """
    True si la cita (hora local, y día de la semana si se da) menos «antes» cae en
    (desde, hasta]. Al mirar un intervalo no se pierde ninguna aunque el bucle se retrase.
    """
    hora = parse_hora(hora or '') or '09:00'
    reloj = time.fromisoformat(hora)
    fecha = (desde + antes).astimezone(tz).date()
    ultima = (hasta + antes).astimezone(tz).date()
    while fecha <= ultima:
        cita = datetime.combine(fecha, reloj, tz).astimezone(timezone.utc) - antes
        if desde < cita <= hasta and dia in (None, fecha.weekday()):
            return True
        fecha += timedelta(days=1)
    return False
