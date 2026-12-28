#!/usr/bin/env python3
"""
Búsqueda de conciertos: Ticketmaster por artista y agendas por país (apis/agenda.py).
"""

import asyncio
import logging
from datetime import datetime
from typing import List, Dict, Optional, Tuple
from telegram import InlineKeyboardMarkup, InlineKeyboardButton

from apis import songkick
from apis.agenda import merge_concerts

logger = logging.getLogger(__name__)


async def search_concerts_for_artist(
    artist_name: str,
    user_services_config: Dict,
    user_id: int = None,
    services: Dict = None,
    database=None,
    user_ticketmaster_key: str = None,
) -> List[Dict]:
    """
    Busca conciertos para un artista en Ticketmaster y en las agendas, filtrando por países del usuario.

    Args:
        artist_name: Nombre del artista
        user_services_config: Dict con claves 'countries' (set) y 'country_filter' (str)
        services: Dict con claves 'ticketmaster_service' y 'agenda_service'
        database: Instancia thread-safe de BD (opcional, para guardar resultados)

    Returns:
        Lista de conciertos encontrados
    """
    ticketmaster = (services or {}).get('ticketmaster_service')
    agenda = (services or {}).get('agenda_service')
    if not ticketmaster and not agenda:
        logger.warning(f"Sin motores disponibles para buscar {artist_name}")
        return []

    # Si el usuario tiene su propia API key, crear instancia temporal con ella
    if user_ticketmaster_key and ticketmaster:
        from apis.ticketmaster import TicketmasterService
        ticketmaster = TicketmasterService(
            api_key=user_ticketmaster_key,
            cache_dir=ticketmaster.cache_dir,
        )

    user_countries = user_services_config.get('countries', set())
    if not user_countries:
        cf = user_services_config.get('country_filter')
        user_countries = {cf} if cf else set()

    # Eliminar valores None o vacíos
    user_countries = {c for c in user_countries if c}
    if not user_countries:
        logger.warning(f"Sin países configurados para buscar {artist_name}")
        return []

    logger.info(f"Buscando conciertos para {artist_name} en países: {user_countries}")

    countries = sorted(user_countries)
    tm_results, agenda_results = await asyncio.gather(
        asyncio.gather(*[_search_ticketmaster(artist_name, code, ticketmaster)
                         for code in countries if ticketmaster]),
        asyncio.gather(*[_search_agenda(artist_name, code, agenda)
                         for code in countries if agenda]),
    )
    unique = merge_concerts(
        [c for result in tm_results for c in result],
        [c for result in agenda_results for c in result],
    )

    if database and unique:
        await _save_concerts(database, unique)
    if database:
        try:
            database.cleanup_old_concerts(days=7)
        except Exception as e:
            logger.warning(f"cleanup_old_concerts: {e}")

    logger.info(f"Búsqueda completada para {artist_name}: {len(unique)} conciertos únicos")
    return unique


def user_concerts(db, user: Dict, artist_names: List[str], countries: set, agenda=None,
                  found: Optional[List[Dict]] = None) -> Tuple[Dict[str, List[Dict]], str]:
    """
    Todos los conciertos futuros de esos artistas en los países del usuario: los guardados en la
    BD, los de las agendas y los de su Songkick (de cualquier artista que siga allí). Con found se
    parte de esos conciertos en vez de la BD y las agendas. Un artista y día repetidos en varias
    fuentes salen una vez.

    Hace peticiones de red: desde el bot, llamarla en un hilo. Devuelve ({artista: conciertos},
    aviso si Songkick ha fallado).
    """
    today = datetime.now().date().isoformat()
    wanted = {c.upper() for c in countries if c}
    names = {n.lower(): n for n in artist_names}
    sources: Dict[str, Dict[str, List[Dict]]] = {}   # artista → fuente → conciertos

    def add(concert: Dict, name: str) -> None:
        here = {(concert.get('country_code') or '').upper(), (concert.get('country') or '').upper()}
        if (concert.get('date') or '') >= today and wanted & here:
            sources.setdefault(name, {}).setdefault(concert.get('source') or '', []).append(
                {**concert, 'artist_name': name})

    if found is None:
        with db.get_connection_context() as conn:
            rows = conn.execute("SELECT * FROM concerts WHERE date >= ? ORDER BY date", (today,)).fetchall()
        for row in map(dict, rows):
            name = names.get((row['artist_name'] or '').lower())
            if name:
                add(row, name)
        for name in names.values() if agenda else ():
            for code in sorted(wanted):
                for concert in agenda.search_concerts(name, code):
                    add(concert, name)
    else:
        for concert in found:
            name = concert.get('artist_name') or concert.get('artist') or 'Artista desconocido'
            add(concert, names.get(name.lower(), name))

    by_artist = {name: sorted(merge_concerts(*by_source.values()), key=lambda c: c['date'])
                 for name, by_source in sources.items()}
    note = ''
    if user.get('songkick_user'):
        try:
            upcoming = [c for c in songkick.get_concerts(user['songkick_user']) if c['date'] >= today]
            songkick.merge_into(by_artist, upcoming, list(artist_names), countries)
        except songkick.SongkickError as e:
            logger.warning(f"Songkick, usuario {user.get('id')}: {e}")
            note = f"⚠️ Faltan los de Songkick: {e}."
    return by_artist, note


def concert_messages(by_artist: Dict[str, List[Dict]], max_length: int = 3900, per_artist: int = 10) -> List[str]:
    """Los conciertos por artista, el más próximo primero, en los menos mensajes posibles."""
    messages, current = [], ''
    for artist, concerts in sorted(by_artist.items(), key=lambda item: item[1][0]['date']):
        lines = [f"*{_esc(artist)}*"] + [_format_concert_line(c) for c in concerts[:per_artist]]
        if len(concerts) > per_artist:
            lines.append(f"...y {len(concerts) - per_artist} más")
        block = '\n'.join(lines)
        if current and len(current) + len(block) + 2 > max_length:
            messages.append(current)
            current = ''
        current += ('\n\n' if current else '') + block
    return messages + ([current] if current else [])


async def _search_ticketmaster(artist_name: str, country_code: str, ticketmaster_service) -> List[Dict]:
    loop = asyncio.get_event_loop()
    try:
        concerts, _ = await loop.run_in_executor(
            None, lambda: ticketmaster_service.search_concerts(artist_name, country_code)
        )
        return concerts
    except Exception as e:
        logger.error(f"Error Ticketmaster {country_code} para {artist_name}: {e}")
        return []


async def _search_agenda(artist_name: str, country_code: str, agenda_service) -> List[Dict]:
    loop = asyncio.get_event_loop()
    try:
        return await loop.run_in_executor(
            None, lambda: agenda_service.search_concerts(artist_name, country_code)
        )
    except Exception as e:
        logger.error(f"Error en agendas {country_code} para {artist_name}: {e}")
        return []


async def search_concerts_global(artist_name: str, ticketmaster_service) -> List[Dict]:
    """Búsqueda global (sin filtro de país) para el scheduler semanal."""
    loop = asyncio.get_event_loop()
    try:
        concerts, _ = await loop.run_in_executor(
            None, lambda: ticketmaster_service.search_concerts_global(artist_name)
        )
        return concerts
    except Exception as e:
        logger.error(f"Error Ticketmaster global para {artist_name}: {e}")
        return []


async def _save_concerts(database, concerts: List[Dict]):
    loop = asyncio.get_event_loop()
    try:
        def _save():
            count = 0
            for c in concerts:
                try:
                    # Normalizar clave: Ticketmaster usa 'artist', DB espera 'artist_name'
                    if 'artist_name' not in c or not c['artist_name']:
                        c = dict(c, artist_name=c.get('artist', ''))
                    database.save_concert(c)
                    count += 1
                except Exception as e:
                    logger.error(f"Error guardando concierto: {e}")
            return count
        saved = await loop.run_in_executor(None, _save)
        logger.debug(f"Guardados {saved}/{len(concerts)} conciertos en BD")
    except Exception as e:
        logger.error(f"Error guardando conciertos: {e}")


def format_concerts_message(
    concerts: List[Dict],
    title: str = "🎵 Conciertos encontrados",
    show_notified: bool = False,
    show_expand_buttons: bool = False,
    user_id: int = None,
) -> Tuple[str, Optional[InlineKeyboardMarkup]]:
    """Formatea lista de conciertos para Telegram."""
    if not concerts:
        return f"{title}\n\n❌ No se encontraron conciertos.", None

    lines = [f"{title}\n"]
    by_artist: Dict[str, List[Dict]] = {}
    for c in concerts:
        artist = c.get('artist_name', 'Artista desconocido')
        by_artist.setdefault(artist, []).append(c)

    for artist, artist_concerts in by_artist.items():
        safe = _esc(artist)
        lines.append(f"*{safe}*:")
        for c in artist_concerts[:5]:
            lines.append(_format_concert_line(c, show_notified))
        if len(artist_concerts) > 5:
            lines.append(f"_...y {len(artist_concerts) - 5} más_")
        lines.append("")

    lines.append(f"📊 Total: {len(concerts)} conciertos")
    return "\n".join(lines), None


def format_single_artist_concerts_complete(
    concerts: List[Dict], artist_name: str, show_notified: bool = False
) -> str:
    """Formatea todos los conciertos futuros de un artista."""
    today = datetime.now().date()
    future = [c for c in concerts if _is_future(c, today)]

    if not future:
        return f"🎵 *{_esc(artist_name)}*\n\n📅 No hay conciertos futuros programados."

    future.sort(key=lambda x: x.get('date', '9999-12-31'))
    lines = [f"🎵 *{_esc(artist_name)} - Próximos conciertos*\n"]

    for i, c in enumerate(future, 1):
        date_str = c.get('date', '')
        time_str = c.get('time', '')
        venue = c.get('venue', 'Lugar desconocido')
        city = c.get('city', '')
        country = c.get('country', '')
        url = c.get('url', '')
        source = c.get('source', '')

        formatted_date = _format_date_with_countdown(date_str, today)
        location_parts = [p for p in [_esc(venue), _esc(city), f"({country})" if country else ''] if p]
        location = ', '.join(location_parts) or 'Ubicación desconocida'

        line = f"*{i}.* {formatted_date}"
        if time_str:
            line += f" a las {time_str}"
        line += "\n"

        if url and url.startswith(('http://', 'https://')):
            line += f"   📍 [{location}]({url.replace(')', '\\)')})"
        else:
            line += f"   📍 {location}"
        line += source_label(source)

        if show_notified and c.get('notified'):
            line += " ✅"

        lines.append(line)
        lines.append("")

    lines.append(f"📊 *Total: {len(future)} conciertos futuros*")
    return "\n".join(lines)


def split_long_message(message: str, max_length: int = 4000) -> List[str]:
    """Divide un mensaje largo en chunks."""
    if len(message) <= max_length:
        return [message]

    chunks, current, current_len = [], [], 0
    for line in message.split('\n'):
        line_len = len(line) + 1
        if current_len + line_len > max_length and current:
            chunks.append('\n'.join(current))
            current, current_len = [line], line_len
        else:
            current.append(line)
            current_len += line_len
    if current:
        chunks.append('\n'.join(current))
    return chunks


# ─── Helpers internos ────────────────────────────────────────────────────────

def source_label(source: str) -> str:
    """« · fuente» si no es Ticketmaster: en RA puede colarse un DJ homónimo."""
    if not source or source.lower() == 'ticketmaster':
        return ''
    return f" · _{_esc(source)}_"


def _esc(text: str) -> str:
    return str(text).replace('*', '\\*').replace('_', '\\_').replace('`', '\\`').replace('[', '\\[')


def _is_future(concert: Dict, today) -> bool:
    date_str = concert.get('date', '')
    if not date_str or len(date_str) < 10:
        return True
    try:
        return datetime.strptime(date_str[:10], '%Y-%m-%d').date() >= today
    except ValueError:
        return True


def _format_date_with_countdown(date_str: str, today) -> str:
    if not date_str or len(date_str) < 10 or '-' not in date_str:
        return date_str or 'Fecha desconocida'
    try:
        d = datetime.strptime(date_str[:10], '%Y-%m-%d')
        formatted = d.strftime('%d/%m/%Y')
        days = (d.date() - today).days
        if days == 0:
            formatted += " (¡HOY!)"
        elif days == 1:
            formatted += " (mañana)"
        elif days <= 7:
            formatted += f" (en {days} días)"
        return formatted
    except ValueError:
        return date_str


def _format_concert_line(concert: Dict, show_notified: bool = False) -> str:
    venue = concert.get('venue', 'Lugar desconocido')
    city = concert.get('city', '')
    date = concert.get('date', 'Fecha desconocida')
    url = concert.get('url', '')
    source = concert.get('source', '')

    if date and len(date) >= 10 and '-' in date:
        try:
            date = datetime.strptime(date[:10], '%Y-%m-%d').strftime('%d/%m/%Y')
        except ValueError:
            pass

    safe_venue = _esc(venue)
    safe_city = _esc(city)
    location = f"{safe_venue}, {safe_city}" if safe_city else safe_venue
    line = f"• {date}: "

    if url and url.startswith(('http://', 'https://')):
        line += f"[{location}]({url.replace(')', '\\)')})"
    else:
        line += location
    line += source_label(source)

    if show_notified and concert.get('notified'):
        line += " ✅"

    return line
