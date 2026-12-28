#!/usr/bin/env python3
"""
Conciertos de los artistas que un usuario sigue en Songkick, por su calendario iCal
público (/users/<usuario>/calendars.ics, permitido en su robots.txt).
"""

import re
from typing import Dict, List, Optional
from urllib.parse import quote

import requests

URL = 'https://www.songkick.com/users/{}/calendars.ics'
HEADERS = {'User-Agent': 'bot_conciertos/1.0 (+https://github.com/volteret4/bot_conciertos)'}

# Songkick da el nombre del país en inglés; el bot filtra por código
COUNTRIES = {
    'spain': 'ES', 'portugal': 'PT', 'france': 'FR', 'germany': 'DE', 'italy': 'IT', 'uk': 'GB',
    'united kingdom': 'GB', 'ireland': 'IE', 'netherlands': 'NL', 'belgium': 'BE', 'luxembourg': 'LU',
    'switzerland': 'CH', 'austria': 'AT', 'denmark': 'DK', 'sweden': 'SE', 'norway': 'NO', 'finland': 'FI',
    'iceland': 'IS', 'poland': 'PL', 'czech republic': 'CZ', 'czechia': 'CZ', 'slovakia': 'SK',
    'hungary': 'HU', 'romania': 'RO', 'bulgaria': 'BG', 'greece': 'GR', 'croatia': 'HR', 'slovenia': 'SI',
    'serbia': 'RS', 'turkey': 'TR', 'estonia': 'EE', 'latvia': 'LV', 'lithuania': 'LT', 'andorra': 'AD',
    'us': 'US', 'united states': 'US', 'canada': 'CA', 'mexico': 'MX', 'argentina': 'AR', 'chile': 'CL',
    'colombia': 'CO', 'peru': 'PE', 'uruguay': 'UY', 'brazil': 'BR', 'japan': 'JP', 'australia': 'AU',
    'new zealand': 'NZ',
}


class SongkickError(Exception):
    """Mensaje apto para enseñárselo al usuario."""


def parse_username(text: str) -> Optional[str]:
    """Usuario a partir de su nombre o de la dirección de su perfil o calendario."""
    text = text.strip()
    in_url = re.search(r'songkick\.com/users/([^/?#\s]+)', text)
    name = in_url[1] if in_url else text.lstrip('@')
    return name if re.fullmatch(r'[\w.-]{1,60}', name) else None


def get_concerts(username: str) -> List[Dict]:
    """Conciertos de sus artistas, ordenados por fecha. Lanza SongkickError."""
    try:
        response = requests.get(URL.format(quote(username, safe='')), params={'filter': 'tracked_artist'},
                                headers=HEADERS, timeout=30)
    except requests.RequestException as e:
        raise SongkickError('Songkick no responde') from e
    if response.status_code == 404:
        raise SongkickError('ese usuario no existe en Songkick')
    if response.status_code != 200:
        raise SongkickError(f'Songkick ha contestado HTTP {response.status_code}')
    text = response.content.decode('utf-8', 'replace')
    if 'BEGIN:VCALENDAR' not in text:
        raise SongkickError('Songkick no ha devuelto un calendario')
    return parse_ics(text)


def parse_ics(text: str) -> List[Dict]:
    text = re.sub(r'\r?\n[ \t]', '', text)  # líneas partidas a 75 caracteres
    events = re.findall(r'BEGIN:VEVENT\r?\n(.*?)END:VEVENT', text, re.S)
    concerts = [c for c in map(_convert, events) if c]
    return sorted(concerts, key=lambda c: c['date'])


def _convert(event: str) -> Optional[Dict]:
    fields = {}
    for line in event.splitlines():
        name, found, value = line.partition(':')
        if name.upper().startswith('URL;'):     # URL;VALUE=URI:https://...
            name = 'URL'
        if found:
            fields.setdefault(name.split(';')[0].upper(), value)
    day = re.match(r'(\d{4})(\d\d)(\d\d)', fields.get('DTSTART', ''))
    summary = re.sub(r'\s*\([^()]*\)$', '', _unescape(fields.get('SUMMARY', '')))
    if not day or not summary:
        return None
    place = [_unescape(p).strip() for p in re.split(r'\\,\s*', fields.get('LOCATION', '')) if p.strip()]
    venue = place[0] if place else ''
    country = place[-1] if len(place) > 1 else ''
    # «Artista at Sala»; los festivales vienen solo con su nombre
    if venue and summary.endswith(f' at {venue}'):
        artist = summary[:-len(f' at {venue}')]
    else:
        artist = summary.rsplit(' at ', 1)[0]
    return {
        'artist_name': artist,
        'name': summary,
        'venue': venue,
        'city': place[-2] if len(place) > 2 else '',
        'country': country,
        'country_code': COUNTRIES.get(country.lower(), ''),
        'date': '-'.join(day.groups()),
        'time': '',
        'url': fields.get('URL', '').split('?')[0],  # los parámetros identifican la cuenta
        'source': 'Songkick',
    }


def _unescape(value: str) -> str:
    return re.sub(r'\\(.)', lambda m: ' ' if m[1] in 'nN' else m[1], value)


def _key(name: str) -> str:
    from apis.agenda import normalize_name
    return normalize_name(name).replace(' ', '')  # «KaseO» = «Kase.O»


def _keys(name: str) -> List[str]:
    """Clave del nombre entero y, en carteles compartidos («A, B, and C»), las de cada parte."""
    parts = re.split(r',\s*(?:and\s+)?|\s+(?:and|&|with)\s+', name)
    return list(dict.fromkeys(k for k in map(_key, [name, *parts]) if k))


def merge_into(by_artist: Dict[str, List[Dict]], concerts: List[Dict],
               followed: List[str], countries: set) -> int:
    """
    Añade a by_artist los conciertos en los países del usuario que no tenga ya (mismo
    artista y día), con el nombre que el artista tiene en el bot. Devuelve cuántos.
    """
    names = {_key(n): n for n in [*followed, *by_artist]}
    wanted = {c.upper() for c in countries}
    seen = {(_key(a), c.get('date')) for a, cs in by_artist.items() for c in cs}
    added = 0
    for concert in concerts:
        keys = _keys(concert['artist_name'])
        if any((k, concert['date']) in seen for k in keys) or (wanted and not wanted & {concert['country_code'], concert['country'].upper()}):
            continue
        key = next((k for k in keys if k in names), keys[0] if keys else '')
        seen.add((key, concert['date']))
        name = names.setdefault(key, concert['artist_name'])
        by_artist.setdefault(name, []).append({**concert, 'artist_name': name})
        by_artist[name].sort(key=lambda c: c.get('date') or '')
        added += 1
    return added
