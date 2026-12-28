#!/usr/bin/env python3
"""
Artistas más escuchados de un usuario, desde ListenBrainz (API pública, sin clave).

Sustituye a Last.fm, que desde diciembre de 2026 solo deja enviar scrobbles.
"""

import logging
from typing import Dict, List, Optional, Tuple
from urllib.parse import quote

import requests

logger = logging.getLogger(__name__)

API = 'https://api.listenbrainz.org/1'
HEADERS = {'User-Agent': 'bot_conciertos/1.0 (+https://github.com/volteret4/bot_conciertos)'}
PAGE_SIZE = 100

# Período del bot → (rango de ListenBrainz, nombre). Son períodos naturales: «year»
# sería el año anterior, no los últimos 12 meses.
PERIODS = {
    'overall': ('all_time', 'De siempre'),
    '12month': ('this_year', 'Este año'),
    '6month': ('half_yearly', 'Semestre pasado'),
    '3month': ('quarter', 'Trimestre pasado'),
    '1month': ('month', 'Mes pasado'),
    '7day': ('week', 'Semana pasada'),
}


class ListenBrainzService:

    def _get(self, path: str, **params) -> Optional[Dict]:
        """payload de la respuesta; {} si no hay datos y None si el usuario no existe."""
        response = requests.get(f'{API}/{path}', params=params, headers=HEADERS, timeout=30)
        if response.status_code == 404:
            return None
        response.raise_for_status()
        if response.status_code == 204:   # existe, pero sin estadísticas en ese período
            return {}
        return response.json().get('payload') or {}

    def get_user_info(self, username: str) -> Optional[Dict]:
        """{'name', 'playcount'} o None si no existe. Lanza RequestException si no responde."""
        data = self._get(f'user/{quote(username, safe="")}/listen-count')
        return None if data is None else {'name': username, 'playcount': int(data.get('count') or 0)}

    def get_top_artists(self, username: str, period: str = 'overall', limit: int = 50) -> Tuple[List[Dict], str]:
        """(artistas con name, playcount, mbid, url y rank; mensaje de estado)."""
        time_range = PERIODS.get(period, PERIODS['overall'])[0]
        artists: List[Dict] = []
        try:
            while len(artists) < limit:
                data = self._get(f'stats/user/{quote(username, safe="")}/artists', range=time_range,
                                 count=min(PAGE_SIZE, limit - len(artists)), offset=len(artists))
                if data is None:
                    return [], f'{username} no existe en ListenBrainz'
                rows = data.get('artists') or []
                for row in rows:
                    mbid = row.get('artist_mbid') or ''
                    artists.append({
                        'name': row.get('artist_name') or '',
                        'playcount': int(row.get('listen_count') or 0),
                        'mbid': mbid,
                        'url': f'https://listenbrainz.org/artist/{mbid}/' if mbid else '',
                        'rank': len(artists) + 1,
                    })
                if not rows or len(artists) >= int(data.get('total_artist_count') or 0):
                    break
        except (requests.RequestException, ValueError) as e:
            logger.warning(f'ListenBrainz no disponible: {type(e).__name__}')
            if not artists:
                return [], 'ListenBrainz no responde'
        artists = [a for a in artists if a['name']]
        if not artists:
            return [], 'sin estadísticas en ese período'
        return artists, f'Se encontraron {len(artists)} artistas'

    def get_period_display_name(self, period: str) -> str:
        return PERIODS.get(period, (None, period))[1]
