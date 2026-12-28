#!/usr/bin/env python3
"""
Agendas de conciertos por país.

En vez de preguntar artista por artista, cada motor descarga la agenda completa
de un país (unas pocas peticiones, en caché) y los artistas se buscan en local.

Motores:
  - Ticketmaster: todos los eventos de música del país.
  - Resident Advisor (ra.co): electrónica, clubes y festivales con su cartel.
  - Conciertos.Club: salas de toda España, también las pequeñas (solo ES, ~3 meses).
  - EscenaenSevilla: la hermana de la anterior para Sevilla, que allí no sale (solo ES).
"""

import json
import logging
import os
import re
import threading
import time
import unicodedata
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple

import requests
from bs4 import BeautifulSoup

logger = logging.getLogger(__name__)

HORIZON_DAYS = 400
_TITLE_SEPARATORS = re.compile(r'\s*(?:[+,:;/|()"“”«»]|\s[-–—]\s)\s*')


def normalize_name(name: str) -> str:
    """Nombre comparable: sin mayúsculas, acentos, puntuación ni guiones raros."""
    text = unicodedata.normalize('NFKD', (name or '').casefold())
    text = ''.join(c for c in text if not unicodedata.combining(c))
    text = text.replace('&', ' and ')
    words = re.sub(r'[\W_]+', ' ', text).strip()
    # Nombres hechos solo de símbolos («!!!»): se comparan tal cual
    return words or (name or '').strip().casefold()


def error_label(error: Exception) -> str:
    """Descripción del error sin la URL, que puede llevar la API key."""
    status = getattr(getattr(error, 'response', None), 'status_code', None)
    return f"HTTP {status}" if status else type(error).__name__


def merge_concerts(*sources: List[Dict]) -> List[Dict]:
    """
    Une resultados de un mismo artista. Dentro de una fuente se deduplica por
    sala+fecha+ciudad; entre fuentes, por fecha (cada una escribe la sala a su
    manera) y gana la primera.
    """
    merged: List[Dict] = []
    seen_dates = set()
    for concerts in sources:
        seen = set()
        accepted = []
        for c in concerts:
            day = c.get('date') or ''
            key = ((c.get('venue') or '').lower(), day, (c.get('city') or '').lower())
            if key in seen or (day and day in seen_dates):
                continue
            seen.add(key)
            accepted.append(c)
        seen_dates.update(c['date'] for c in accepted if c.get('date'))
        merged.extend(accepted)
    return merged


class TicketmasterAgenda:
    """Todos los eventos de música de un país en Ticketmaster."""

    name = 'ticketmaster'
    label = 'Ticketmaster: giras y salas grandes'
    PAGE_SIZE = 200
    MAX_RESULTS = 1000   # la API no pagina más allá: hay que partir por fechas
    MAX_REQUESTS = 60    # los países enormes (US) se quedan en la búsqueda por artista

    def __init__(self, ticketmaster, pause: float = 0.25):
        self.tm = ticketmaster
        self.pause = pause

    def fetch(self, country_code: str) -> List[Dict]:
        start = date.today()
        self._requests = 0
        events: Dict[str, Dict] = {}
        self._fetch_range(country_code, start, start + timedelta(days=HORIZON_DAYS), events)
        return [e for e in (self._convert(ev) for ev in events.values()) if e]

    def _page(self, country_code: str, start: date, end: date, page: int) -> Dict:
        self._requests += 1
        if self._requests > self.MAX_REQUESTS:
            raise RuntimeError(f"agenda de {country_code} demasiado grande")
        response = requests.get(self.tm.base_url, timeout=20, params={
            'countryCode': country_code,
            'segmentName': 'Music',
            'startDateTime': f"{start}T00:00:00Z",
            'endDateTime': f"{end}T23:59:59Z",
            'size': self.PAGE_SIZE,
            'page': page,
            'sort': 'date,asc',
            'apikey': self.tm.api_key,
        })
        response.raise_for_status()
        time.sleep(self.pause)
        return response.json()

    def _fetch_range(self, country_code: str, start: date, end: date, events: Dict):
        data = self._page(country_code, start, end, 0)
        info = data.get('page', {})
        if info.get('totalElements', 0) > self.MAX_RESULTS and start < end:
            middle = start + (end - start) // 2
            self._fetch_range(country_code, start, middle, events)
            self._fetch_range(country_code, middle + timedelta(days=1), end, events)
            return
        last_page = min(info.get('totalPages', 1), self.MAX_RESULTS // self.PAGE_SIZE)
        for page in range(last_page or 1):
            if page:
                data = self._page(country_code, start, end, page)
            for event in data.get('_embedded', {}).get('events', []):
                events[event.get('id')] = event

    def _convert(self, event: Dict) -> Optional[Dict]:
        concert = self.tm._event_to_concert(event, '')
        if concert is None:
            return None
        attractions = event.get('_embedded', {}).get('attractions', [])
        if attractions:
            performers = [a.get('name', '') for a in attractions]
        else:
            # Sin artistas: trozos del título («Fulano + Mengano», «Fulano: Gira 2027»)
            title = event.get('name', '')
            performers = [title] + _TITLE_SEPARATORS.split(title)
        concert['performers'] = [p for p in performers if p]
        return concert


class ResidentAdvisorAgenda:
    """Agenda de un país en ra.co, por el GraphQL que usa su propia web (sin clave)."""

    name = 'ra'
    label = 'Resident Advisor: electrónica y clubes'
    URL = 'https://ra.co/graphql'
    PAGE_SIZE = 100
    MAX_PAGES = 20  # por zona
    HEADERS = {
        'User-Agent': 'bot_conciertos/1.0 (+https://github.com/volteret4/bot_conciertos)',
        'Referer': 'https://ra.co/events',
    }
    # Zonas de RA que no son una ciudad
    REGIONS = {'north', 'south', 'east', 'west', 'all'}
    AREAS_QUERY = 'query($c:String){country(urlCode:$c){name areas{id name}}}'
    EVENTS_QUERY = (
        'query($f:FilterInputDtoInput,$p:Int,$s:Int){'
        'eventListings(filters:$f,page:$p,pageSize:$s){totalResults data{event{'
        'id title date startTime contentUrl artists{name} venue{name}}}}}'
    )

    def __init__(self, pause: float = 0.5):
        self.pause = pause

    def _query(self, query: str, variables: Dict) -> Dict:
        response = requests.post(self.URL, headers=self.HEADERS, timeout=20,
                                 json={'query': query, 'variables': variables})
        response.raise_for_status()
        time.sleep(self.pause)
        body = response.json()
        if body.get('errors') or not body.get('data'):
            raise ValueError('respuesta GraphQL con errores')
        return body['data']

    def fetch(self, country_code: str) -> List[Dict]:
        countries = self._query(self.AREAS_QUERY, {'c': country_code.lower()}).get('country') or []
        if isinstance(countries, dict):
            countries = [countries]
        concerts: Dict[str, Dict] = {}
        for country in countries:
            for area in country.get('areas') or []:
                for event in self._area_events(area):
                    concert = self._convert(event, area['name'], country['name'], country_code)
                    concerts.setdefault(concert['id'], concert)
        return list(concerts.values())

    def _area_events(self, area: Dict) -> List[Dict]:
        today = date.today()
        filters = {
            'areas': {'eq': int(area['id'])},
            'listingDate': {'gte': str(today), 'lte': str(today + timedelta(days=HORIZON_DAYS))},
        }
        events, received = [], 0
        for page in range(1, self.MAX_PAGES + 1):
            listing = self._query(
                self.EVENTS_QUERY, {'f': filters, 'p': page, 's': self.PAGE_SIZE}
            )['eventListings']
            rows = listing.get('data') or []
            received += len(rows)
            events.extend(row['event'] for row in rows if row.get('event'))
            if not rows or received >= listing.get('totalResults', 0):
                return events
        logger.warning(f"RA: agenda de {area['name']} recortada a {received} eventos")
        return events

    def _convert(self, event: Dict, area: str, country: str, country_code: str) -> Dict:
        start = event.get('startTime') or ''
        path = event.get('contentUrl') or f"/events/{event['id']}"
        return {
            'name': event.get('title') or '',
            'venue': (event.get('venue') or {}).get('name') or '',
            'city': '' if area.lower() in self.REGIONS else area,
            'country': country,
            'country_code': country_code.upper(),
            'date': (event.get('date') or '')[:10],
            'time': start[11:19],
            'url': f"https://ra.co{path}",
            'source': 'Resident Advisor',
            'id': f"ra-{event['id']}",
            'performers': [a['name'] for a in event.get('artists') or [] if a.get('name')],
        }


class ConciertosClubAgenda:
    """Agenda de España de conciertos.club: su portada la trae entera en JSON (una petición)."""

    name = 'conciertosclub'
    label = 'Conciertos.Club: salas de España'
    country = 'ES'
    URL = 'https://conciertos.club'
    HEADERS = {'User-Agent': ResidentAdvisorAgenda.HEADERS['User-Agent']}
    MARKER = 'window.CONCIERTOS_DATA ='

    def fetch(self, country_code: str) -> List[Dict]:
        if country_code.upper() != 'ES':
            return []
        response = requests.get(self.URL + '/', headers=self.HEADERS, timeout=60)
        response.raise_for_status()
        response.encoding = 'utf-8'
        _, found, data = response.text.partition(self.MARKER)
        if not found:
            raise RuntimeError('la portada ya no trae CONCIERTOS_DATA')
        rows, _ = json.JSONDecoder().raw_decode(data.lstrip())
        return [self._convert(row) for row in rows if row.get('artista')]

    def _convert(self, row: Dict) -> Dict:
        title = row['artista']
        venue = row.get('local') or {}
        return {
            'name': row.get('evento') or title,
            'venue': venue.get('nombre') or '',
            'city': venue.get('ciudad') or venue.get('provincia') or '',
            'country': 'Spain',
            'country_code': 'ES',
            'date': row.get('fecha_dia') or '',
            'time': row.get('hora') or '',
            'url': self.URL + (row.get('url') or ''),
            'source': 'Conciertos.Club',
            'id': f"cc-{row.get('id')}",
            'performers': [p for p in [title] + _TITLE_SEPARATORS.split(title) if p],
        }


class EscenaSevillaAgenda:
    """Agenda de Sevilla de escenaensevilla.es: una página HTML con microdatos MusicEvent."""

    name = 'escenaensevilla'
    label = 'EscenaenSevilla: Sevilla'
    country = 'ES'
    URL = 'https://www.escenaensevilla.es'
    HEADERS = ConciertosClubAgenda.HEADERS

    def fetch(self, country_code: str) -> List[Dict]:
        if country_code.upper() != 'ES':
            return []
        response = requests.get(self.URL + '/conciertos', headers=self.HEADERS, timeout=60)
        response.raise_for_status()
        page = BeautifulSoup(response.content.decode('cp1252', 'replace'), 'html.parser')
        items = page.select('li[itemtype$="/MusicEvent"]')
        if not items:
            raise RuntimeError('la página ya no trae MusicEvent')
        return [c for c in map(self._convert, items) if c]

    def _convert(self, item) -> Optional[Dict]:
        link = item.select_one('a.nombre')
        start = item.select_one('meta[itemprop="startDate"]')
        if not link or not start:
            return None
        path = link.get('href') or ''
        day = start.get('content', '')[:10]
        # Con varias funciones, startDate es la primera y la de esta fila va en la URL
        session = re.search(r'/(\d{9,})$', path)
        if session:
            # Hora de España sin depender de tzdata; en verano solo fallaría de 0:00 a 1:00
            local = datetime.fromtimestamp(int(session[1]), timezone(timedelta(hours=1)))
            day = local.date().isoformat()
        titles = [t for t in (s.get_text(' ', strip=True) for s in link.select('strong')) if t]
        groups = [m.get('content', '') for m in item.select('[itemprop="performer"] meta[itemprop="name"]')]
        time_ = item.select_one('.time')
        venue = item.select_one('a.local')
        names = groups + titles
        return {
            'name': titles[0] if titles else '',
            'venue': venue.get_text(' ', strip=True) if venue else '',
            'city': 'Sevilla',
            'country': 'Spain',
            'country_code': 'ES',
            'date': day,
            'time': time_.get_text(strip=True) if time_ else '',
            'url': self.URL + path,
            'source': 'EscenaenSevilla',
            'id': f"es-{path}",
            'performers': [p for n in names for p in [n] + _TITLE_SEPARATORS.split(n) if p],
        }


class AgendaService:
    """Busca artistas en las agendas por país, con caché en disco."""

    RETRY_SECONDS = 3600  # tras un fallo no se reintenta la descarga hasta pasado este rato
    STALE_DAYS = 7        # si la descarga falla, se usa la última agenda si no es más vieja

    def __init__(self, engines: List, cache_dir, cache_hours: int = 24):
        self.engines = engines
        self.cache_dir = Path(cache_dir)
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        self.cache_hours = cache_hours
        self._memory: Dict[Tuple[str, str], Tuple[float, Dict[str, List[Dict]]]] = {}
        self._locks: Dict[Tuple[str, str], threading.Lock] = {}
        self._guard = threading.Lock()

    def sources(self, countries) -> List[str]:
        """Descripción de los motores que cubren alguno de esos países."""
        wanted = {c.upper() for c in countries if c}
        return [e.label for e in self.engines if wanted and getattr(e, 'country', None) in {None, *wanted}]

    def search_concerts(self, artist_name: str, country_code: str) -> List[Dict]:
        """Conciertos futuros del artista en el país, según todas las agendas."""
        wanted = normalize_name(artist_name)
        if not wanted or not country_code:
            return []
        today = date.today().isoformat()
        found = []
        for engine in self.engines:
            index = self._index(engine, country_code.upper())
            found.append([
                {**{k: v for k, v in c.items() if k != 'performers'}, 'artist': artist_name}
                for c in index.get(wanted, [])
                if not c.get('date') or c['date'] >= today
            ])
        return merge_concerts(*found)

    def _index(self, engine, country_code: str) -> Dict[str, List[Dict]]:
        key = (engine.name, country_code)
        with self._guard:
            lock = self._locks.setdefault(key, threading.Lock())
        # Una sola descarga por agenda aunque haya varias búsquedas a la vez
        with lock:
            expires, index = self._memory.get(key, (0, {}))
            if time.time() < expires:
                return index
            expires, events = self._load(engine, country_code)
            index = {}
            for event in events:
                for performer in {normalize_name(p) for p in event.get('performers', [])}:
                    index.setdefault(performer, []).append(event)
            self._memory[key] = (expires, index)
            return index

    def _load(self, engine, country_code: str) -> Tuple[float, List[Dict]]:
        path = self.cache_dir / f"{engine.name}_{country_code}.json"
        now = time.time()
        saved_at, saved = 0.0, []
        try:
            data = json.loads(path.read_text(encoding='utf-8'))
            saved_at, saved = float(data['timestamp']), data['events']
        except FileNotFoundError:
            pass
        except (OSError, ValueError, KeyError, TypeError) as e:
            logger.warning(f"Agenda {path.name} ilegible: {type(e).__name__}")

        expires = saved_at + self.cache_hours * 3600
        if now < expires:
            return expires, saved

        try:
            events = engine.fetch(country_code)
        except Exception as e:
            detail = str(e) if isinstance(e, RuntimeError) else error_label(e)
            usable = now - saved_at < self.STALE_DAYS * 86400
            logger.error(f"Agenda {engine.name} {country_code} no disponible ({detail})"
                         + (", se usa la última guardada" if usable else ""))
            return now + self.RETRY_SECONDS, saved if usable else []

        logger.info(f"Agenda {engine.name} {country_code}: {len(events)} eventos")
        try:
            tmp = path.with_suffix('.tmp')
            tmp.write_text(json.dumps({'timestamp': now, 'events': events}, ensure_ascii=False),
                           encoding='utf-8')
            tmp.replace(path)
        except OSError as e:
            logger.warning(f"No se pudo guardar la agenda {path.name}: {e}")
        return now + self.cache_hours * 3600, events


def build_agenda(ticketmaster, cache_dir) -> Optional[AgendaService]:
    """Agenda con los motores disponibles. AGENDA_MOTORES elige cuáles (ver el valor por defecto)."""
    wanted = {m.strip().lower()
              for m in os.environ.get('AGENDA_MOTORES', 'ticketmaster,ra,conciertosclub,escenaensevilla').split(',')}
    engines = []
    if 'ticketmaster' in wanted and ticketmaster:
        engines.append(TicketmasterAgenda(ticketmaster))
    if 'ra' in wanted:
        engines.append(ResidentAdvisorAgenda())
    if 'conciertosclub' in wanted:
        engines.append(ConciertosClubAgenda())
    if 'escenaensevilla' in wanted:
        engines.append(EscenaSevillaAgenda())
    return AgendaService(engines, cache_dir) if engines else None
