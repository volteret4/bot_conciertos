#!/usr/bin/env python3
"""
Servicio de notificaciones semanales para tumtumpá.

Lógica:
  - Una vez a la semana, para cada usuario con notificaciones habilitadas,
    busca en Ticketmaster y Resident Advisor los conciertos de sus artistas (filtrados por país)
    y obtiene los próximos discos de Muspy.
  - Envía un único mensaje resumen semanal a cada usuario.
  - El día y la hora de notificación son configurables por usuario.
    Por defecto: lunes a las 09:00.

El proceso principal ejecuta un bucle que:
  1. Cada minuto comprueba si es la hora de algún usuario.
  2. Si coincide día+hora, genera y envía el resumen semanal.
  3. Rastrea el último envío por usuario para no repetir en la misma semana.
"""

import os
import asyncio
import logging
import time
from datetime import datetime, timedelta, date
from typing import List, Dict, Optional, Set, Tuple

import requests

from apis import songkick
from apis.agenda import merge_concerts
from concert_search import source_label

logging.basicConfig(
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    level=logging.INFO
)
logger = logging.getLogger(__name__)

DAYS_ES = ['lunes', 'martes', 'miércoles', 'jueves', 'viernes', 'sábado', 'domingo']


class WeeklyNotificationService:
    """Servicio de notificaciones semanales."""

    def __init__(self, db_path: str, telegram_token: str):
        self.db_path = db_path
        self.telegram_api_url = f"https://api.telegram.org/bot{telegram_token}"

        self.ticketmaster = None
        self.agenda = None
        self.muspy_service = None
        self.gcal_service = None

        # Rastrea última semana procesada por usuario
        self._last_notified_week: Dict[int, str] = {}
        self._last_searched_week: Dict[int, str] = {}
        # Evita doble notificación de release-day en el mismo minuto
        self._release_day_notified_today: Set[Tuple[int, int]] = set()  # {(user_id, release_id)}

        self._init_services()

    def _init_services(self):
        BASE_DIR = os.path.dirname(os.path.abspath(__file__))
        CACHE_DIR = os.path.join(BASE_DIR, "cache")
        os.makedirs(CACHE_DIR, exist_ok=True)

        tm_key = os.environ.get("TICKETMASTER_API_KEY")
        if tm_key:
            try:
                from apis.ticketmaster import TicketmasterService
                self.ticketmaster = TicketmasterService(
                    api_key=tm_key,
                    cache_dir=os.path.join(CACHE_DIR, "ticketmaster")
                )
                logger.info("✅ Ticketmaster inicializado")
            except Exception as e:
                logger.error(f"Error inicializando Ticketmaster: {e}")
        else:
            logger.warning("⚠️ TICKETMASTER_API_KEY no configurada")

        try:
            from apis.agenda import build_agenda
            self.agenda = build_agenda(self.ticketmaster, os.path.join(CACHE_DIR, "agenda"))
        except Exception as e:
            logger.error(f"Error inicializando las agendas por país: {e}")

        try:
            from apis.muspy_service import MuspyService
            self.muspy_service = MuspyService()
            logger.info("✅ MuspyService inicializado")
        except Exception as e:
            logger.error(f"Error inicializando MuspyService: {e}")

        gcal_id = os.environ.get("GOOGLE_CLIENT_ID")
        gcal_secret = os.environ.get("GOOGLE_CLIENT_SECRET")
        if gcal_id and gcal_secret:
            try:
                from apis.google_calendar import GoogleCalendarService
                self.gcal_service = GoogleCalendarService(gcal_id, gcal_secret)
                logger.info("✅ GoogleCalendarService inicializado")
            except Exception as e:
                logger.error(f"Error inicializando GoogleCalendarService: {e}")

    # ─── Base de datos ────────────────────────────────────────────────────────

    def _get_db(self):
        import sqlite3
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def get_users_for_time(self, day: int, time_str: str) -> List[Dict]:
        """Usuarios con notificaciones habilitadas para este día y hora."""
        conn = self._get_db()
        try:
            cur = conn.cursor()
            cur.execute("""
                SELECT * FROM users
                WHERE notification_enabled = 1
                  AND notification_day = ?
                  AND notification_time = ?
            """, (day, time_str))
            return [dict(row) for row in cur.fetchall()]
        except Exception as e:
            logger.error(f"Error obteniendo usuarios para notificación: {e}")
            return []
        finally:
            conn.close()

    def get_followed_artists(self, user_id: int) -> List[Dict]:
        """Artistas seguidos por el usuario."""
        conn = self._get_db()
        try:
            cur = conn.cursor()
            cur.execute("""
                SELECT a.id, a.name, a.mbid
                FROM artists a
                JOIN user_followed_artists ufa ON ufa.artist_id = a.id
                WHERE ufa.user_id = ?
                ORDER BY a.name
            """, (user_id,))
            return [dict(row) for row in cur.fetchall()]
        except Exception as e:
            logger.error(f"Error obteniendo artistas de usuario {user_id}: {e}")
            return []
        finally:
            conn.close()

    def get_user_countries(self, user: Dict) -> Set[str]:
        """Países configurados para el usuario."""
        try:
            from apis.country_state_city import CountryCityService
            ccs_key = os.environ.get("COUNTRY_CITY_API_KEY")
            if ccs_key:
                ccs = CountryCityService(api_key=ccs_key, db_path=self.db_path)
                codes = ccs.get_user_country_codes(user['id'])
                if codes:
                    return codes
        except Exception:
            pass
        cf = user.get('country_filter') or None
        return {cf} if cf else set()

    def get_muspy_credentials(self, user_id: int) -> Optional[Tuple[str, str, str]]:
        """Devuelve (email, password, userid) de Muspy o None."""
        conn = self._get_db()
        try:
            cur = conn.cursor()
            cur.execute(
                "SELECT muspy_email, muspy_password, muspy_userid FROM users WHERE id = ?",
                (user_id,)
            )
            row = cur.fetchone()
            if row and row[0]:
                return row[0], row[1], row[2]
            return None
        except Exception as e:
            logger.error(f"Error obteniendo credenciales Muspy: {e}")
            return None
        finally:
            conn.close()

    def _cleanup_old_concerts(self, days: int = 7) -> int:
        """Elimina conciertos con fecha anterior a hoy - days días."""
        conn = self._get_db()
        try:
            cur = conn.cursor()
            cur.execute(
                "DELETE FROM concerts WHERE date < date('now', ?)",
                (f"-{days} days",)
            )
            deleted = cur.rowcount
            conn.commit()
            if deleted:
                logger.info(f"Limpiados {deleted} conciertos con fecha > {days} días atrás")
            return deleted
        except Exception as e:
            logger.error(f"Error limpiando conciertos antiguos: {e}")
            return 0
        finally:
            conn.close()

    def save_concert(self, concert: Dict) -> Optional[int]:
        """Guarda un concierto en la BD, devuelve su ID."""
        concert_hash = _make_hash(concert)
        conn = self._get_db()
        try:
            cur = conn.cursor()
            cur.execute("SELECT id FROM concerts WHERE concert_hash = ?", (concert_hash,))
            row = cur.fetchone()
            if row:
                return row[0]
            cur.execute("""
                INSERT INTO concerts
                  (artist_name, concert_name, venue, city, country, country_code, date, time, url, source, concert_hash)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                concert.get('artist_name') or concert.get('artist', ''),
                concert.get('concert_name') or concert.get('name', ''),
                concert.get('venue', ''),
                concert.get('city', ''),
                concert.get('country', ''),
                concert.get('country_code', ''),
                concert.get('date', ''),
                concert.get('time', ''),
                concert.get('url', ''),
                concert.get('source', 'ticketmaster'),
                concert_hash,
            ))
            conn.commit()
            return cur.lastrowid
        except Exception as e:
            logger.error(f"Error guardando concierto: {e}")
            return None
        finally:
            conn.close()

    # ─── Búsqueda de conciertos ───────────────────────────────────────────────

    def search_concerts_for_artist(self, artist_name: str, country_codes: Set[str]) -> List[Dict]:
        """Busca por artista y países del usuario en Ticketmaster y en las agendas."""
        from_ticketmaster: List[Dict] = []
        from_agenda: List[Dict] = []

        for code in sorted(country_codes):
            try:
                if self.ticketmaster:
                    concerts, _ = self.ticketmaster.search_concerts(artist_name, code)
                    from_ticketmaster.extend(concerts)
            except Exception as e:
                logger.error(f"Error buscando {artist_name} en {code}: {e}")
            try:
                if self.agenda:
                    from_agenda.extend(self.agenda.search_concerts(artist_name, code))
            except Exception as e:
                logger.error(f"Error en agendas para {artist_name} en {code}: {e}")

        return merge_concerts(from_ticketmaster, from_agenda)

    # ─── Formateo de mensajes ─────────────────────────────────────────────────

    def format_weekly_summary(
        self,
        user: Dict,
        concerts_by_artist: Dict[str, List[Dict]],
        releases: List[Dict],
        muspy_note: str = "Sin lanzamientos próximos en Muspy.",
    ) -> str:
        """Genera el mensaje resumen semanal."""
        today = date.today()
        week_num = today.isocalendar()[1]
        notification_time = user.get('notification_time', '09:00')
        notification_day = user.get('notification_day', 0)
        day_name = DAYS_ES[notification_day]

        lines = [f"🎵 *Resumen semanal* — semana {week_num}\n"]

        # ── Conciertos ────────────────────────────────────────────────────────
        total_concerts = sum(len(v) for v in concerts_by_artist.values())
        if total_concerts:
            lines.append("🎤 *Conciertos próximos:*")
            for artist, cons in sorted(concerts_by_artist.items()):
                if not cons:
                    continue
                lines.append(f"\n*{_esc(artist)}*")
                for c in cons:
                    date_str = c.get('date', '')
                    venue = c.get('venue', '')
                    city = c.get('city', '')
                    url = c.get('url', '')
                    try:
                        d = datetime.strptime(date_str[:10], '%Y-%m-%d')
                        formatted_date = d.strftime('%d/%m/%Y')
                    except (ValueError, IndexError):
                        formatted_date = date_str
                    location_parts = [p for p in [_esc(venue), _esc(city)] if p]
                    location = ', '.join(location_parts) or 'Lugar por confirmar'
                    label = source_label(c.get('source', ''))
                    if url and url.startswith('http'):
                        lines.append(f"  • {formatted_date}: [{location}]({url.replace(')', '\\)')}){label}")
                    else:
                        lines.append(f"  • {formatted_date}: {location}{label}")
        else:
            lines.append("🎤 *Conciertos:* No hay conciertos en tus países esta semana.")

        # ── Discos ────────────────────────────────────────────────────────────
        if releases:
            lines.append("\n💿 *Próximos lanzamientos:*")
            for rel in releases:
                if not self.muspy_service:
                    continue
                artist_name = self.muspy_service.extract_artist_name(rel)
                title = self.muspy_service.extract_title(rel)
                rel_type = self.muspy_service.extract_release_type(rel)
                rel_date = rel.get('date', '')
                try:
                    d = datetime.strptime(rel_date[:10], '%Y-%m-%d')
                    formatted_date = d.strftime('%d/%m/%Y')
                except (ValueError, IndexError):
                    formatted_date = rel_date
                type_str = f" [{rel_type}]" if rel_type else ""
                lines.append(
                    f"  • {formatted_date}: *{_esc(artist_name)}* — {_esc(title)}{_esc(type_str)}"
                )
        else:
            lines.append(f"\n💿 *Lanzamientos:* {_esc(muspy_note)}")

        lines.append(
            f"\n_Próxima actualización: el {day_name} que viene a las {notification_time}_"
        )
        return "\n".join(lines)

    # ─── Envío Telegram ───────────────────────────────────────────────────────

    async def send_message(self, chat_id: int, text: str) -> bool:
        try:
            resp = requests.post(
                f"{self.telegram_api_url}/sendMessage",
                json={
                    'chat_id': chat_id,
                    'text': text,
                    'parse_mode': 'Markdown',
                    'disable_web_page_preview': True,
                },
                timeout=15,
            )
            if resp.status_code == 200:
                return True
            logger.error(f"Error enviando mensaje a {chat_id}: {resp.status_code} {resp.text[:200]}")
            return False
        except Exception as e:
            logger.error(f"Excepción enviando mensaje: {e}")
            return False

    # ─── Búsqueda de datos (fase 1, 2h antes) ────────────────────────────────

    async def search_for_user(self, user: Dict):
        """
        Fase 1: busca conciertos en Ticketmaster y en las agendas y guarda en BD.
        Se ejecuta 2 horas antes de la hora de notificación.
        """
        user_id = user['id']
        artists = self.get_followed_artists(user_id)
        if not artists:
            return

        countries = self.get_user_countries(user)
        if not countries:
            logger.info(f"[Búsqueda] Usuario {user_id} sin países configurados, omitiendo")
            return

        logger.info(f"[Búsqueda] Usuario {user_id}: {len(artists)} artistas, países: {countries}")

        # Limpiar conciertos con fecha anterior a hoy-7 días
        self._cleanup_old_concerts()

        for artist in artists:
            # En un hilo: la primera búsqueda descarga las agendas y bloquearía el bot
            concerts = await asyncio.to_thread(
                self.search_concerts_for_artist, artist['name'], countries
            )
            for c in concerts:
                self.save_concert(c)
            await asyncio.sleep(0.5)

        logger.info(f"[Búsqueda] Completada para usuario {user_id}")

    # ─── Notificación (fase 2, a la hora configurada) ─────────────────────────

    async def process_user(self, user: Dict):
        """
        Fase 2: lee los conciertos ya guardados en BD, obtiene discos de Muspy
        y envía el resumen semanal al usuario.
        """
        user_id = user['id']
        chat_id = user['chat_id']

        artists = self.get_followed_artists(user_id)
        if not artists and not user.get('songkick_user'):
            logger.info(f"Usuario {user_id} sin artistas seguidos, omitiendo")
            return

        countries = self.get_user_countries(user)

        # Leer conciertos de la BD (ya buscados en la fase 1)
        concerts_by_artist: Dict[str, List[Dict]] = {}
        artist_names = {a['name'] for a in artists}
        conn = self._get_db()
        try:
            today_str = date.today().isoformat()
            cur = conn.cursor()
            artist_names_lower = [n.lower() for n in artist_names]
            cur.execute("""
                SELECT artist_name, concert_name, venue, city, country, country_code,
                       date, time, url, source, concert_hash
                FROM concerts
                WHERE date >= ? AND LOWER(artist_name) IN ({})
                ORDER BY date
            """.format(','.join('?' * len(artist_names_lower))),
            [today_str] + artist_names_lower)

            upper_countries = {c.upper() for c in countries} if countries else set()
            seen_concerts: Set[Tuple] = set()
            for row in cur.fetchall():
                r = dict(row)
                # Filtrar por países del usuario (acepta código ISO o nombre completo)
                if upper_countries:
                    country_val = (r.get('country') or '').upper()
                    code_val = (r.get('country_code') or '').upper()
                    if country_val not in upper_countries and code_val not in upper_countries:
                        continue
                # Deduplicar por (artist_lower, date, city_lower) para evitar duplicados de BD
                dedup_key = (
                    r['artist_name'].lower(),
                    r.get('date', ''),
                    (r.get('city') or '').lower(),
                )
                if dedup_key in seen_concerts:
                    continue
                seen_concerts.add(dedup_key)
                concerts_by_artist.setdefault(r['artist_name'], []).append(r)
        except Exception as e:
            logger.error(f"Error leyendo conciertos de BD para usuario {user_id}: {e}")
        finally:
            conn.close()

        if user.get('songkick_user'):
            try:
                found = await asyncio.to_thread(songkick.get_concerts, user['songkick_user'])
                added = songkick.merge_into(concerts_by_artist, found, sorted(artist_names), countries)
                logger.info(f"Songkick, usuario {user_id}: {added} conciertos que no estaban")
            except songkick.SongkickError as e:
                logger.warning(f"Songkick, usuario {user_id}: {e}")

        # Discos de Muspy: obtener TODOS los futuros, guardar en BD y filtrar a 90 días para el resumen
        releases: List[Dict] = []
        muspy_note = "Sin lanzamientos próximos en Muspy."
        muspy_creds = self.get_muspy_credentials(user_id)
        if muspy_creds and self.muspy_service:
            email, password, userid = muspy_creds
            try:
                future_releases, status = await asyncio.to_thread(
                    self.muspy_service.get_user_releases, email, password, userid)
                if not future_releases:
                    logger.warning(f"Muspy, usuario {user_id}: {status}")
                    muspy_note = f"Muspy no ha dado lanzamientos ({status})."
                today = date.today()
                cutoff = today + timedelta(days=90)

                # Guardar todos los releases futuros en BD (independientemente de la ventana de 90 días)
                await self._save_releases_for_user(user_id, future_releases)

                for rel in future_releases:
                    rel_date_str = rel.get('date', '')
                    try:
                        rel_date = datetime.strptime(rel_date_str[:10], '%Y-%m-%d').date()
                        if today <= rel_date <= cutoff:
                            releases.append(rel)
                    except (ValueError, IndexError):
                        pass
                releases.sort(key=lambda r: r.get('date', ''))
            except Exception as e:
                logger.error(f"Error obteniendo lanzamientos Muspy para usuario {user_id}: {e}")
                muspy_note = "Error consultando Muspy."
        elif not muspy_creds:
            muspy_note = "Muspy no está conectado. Usa /muspy para recibir los discos nuevos."

        if not concerts_by_artist and not releases:
            logger.info(f"Sin novedades para usuario {user_id}, no se envía mensaje")
            return

        message = self.format_weekly_summary(user, concerts_by_artist, releases, muspy_note)

        if len(message) > 4000:
            for chunk in _split_message(message):
                await self.send_message(chat_id, chunk)
                await asyncio.sleep(0.3)
        else:
            await self.send_message(chat_id, message)

        logger.info(f"Resumen semanal enviado a usuario {user_id}")

        all_concerts = [c for cs in concerts_by_artist.values() for c in cs]

        # Auto-push a Google Calendar (best-effort)
        if self.gcal_service:
            await self._push_gcal_for_user(user_id, all_concerts, releases)

        # Auto-push a Radicale (best-effort)
        await self._push_radicale_for_user(user_id, all_concerts, releases)

    # ─── Releases: guardar y buscar vídeo ─────────────────────────────────────

    async def _save_releases_for_user(self, user_id: int, muspy_releases: List[Dict]):
        """
        Persiste en BD todos los releases futuros obtenidos de Muspy y los vincula al usuario.
        Para cada release nuevo sin URL de YouTube, lanza una búsqueda en background.
        """
        from database import ArtistTrackerDatabase
        db = ArtistTrackerDatabase(self.db_path)

        for rel in muspy_releases:
            try:
                artist_name = self.muspy_service.extract_artist_name(rel)
                release_title = self.muspy_service.extract_title(rel)
                release_date = rel.get('date', '')[:10] if rel.get('date') else None
                release_type = self.muspy_service.extract_release_type(rel)
                mb_release_id = self.muspy_service.extract_release_mbid(rel)
                artist_mbid = self.muspy_service.extract_artist_mbid(rel)

                if not artist_name or not release_title:
                    continue

                release_id = db.save_release(
                    artist_name=artist_name,
                    artist_mbid=artist_mbid,
                    release_title=release_title,
                    release_date=release_date,
                    release_type=release_type,
                    mb_release_id=mb_release_id,
                )
                if not release_id:
                    continue

                is_new = db.link_user_release(user_id, release_id)

                # Buscar URL de YouTube en background si es un release nuevo sin URL
                if is_new and db.release_needs_yt_search(release_id):
                    asyncio.create_task(self._search_and_save_yt(
                        release_id, artist_name, release_title,
                        release_date or '', release_type, artist_mbid, mb_release_id,
                    ))

            except Exception as e:
                logger.warning(f"Error procesando release para guardar: {e}")

    async def _search_and_save_yt(
        self,
        release_id: int,
        artist_name: str,
        release_title: str,
        release_date: str,
        release_type: str,
        artist_mbid: Optional[str],
        mb_release_id: Optional[str] = None,
    ):
        """Busca el vídeo de YouTube en un executor (sin bloquear el loop) y guarda el resultado."""
        try:
            from apis.youtube_search import find_youtube_for_release
            from database import ArtistTrackerDatabase

            loop = asyncio.get_event_loop()
            url, query = await loop.run_in_executor(
                None,
                find_youtube_for_release,
                artist_name, release_title, release_date, release_type, artist_mbid, mb_release_id,
            )

            if url:
                ArtistTrackerDatabase(self.db_path).set_release_yt_url(release_id, url, query)
                logger.info(f"YT URL guardada para release {release_id}: {url}")
            else:
                logger.info(f"No se encontró vídeo de YT para release {release_id} ('{release_title}')")

        except Exception as e:
            logger.error(f"Error en búsqueda YT para release {release_id}: {e}")

    # ─── Auto-push a Google Calendar ─────────────────────────────────────────

    async def _push_gcal_for_user(self, user_id: int, concerts: List[Dict], releases: List[Dict]):
        """
        Empuja conciertos y/o lanzamientos a Google Calendar según lo configurado por el usuario.
        Opera en background — los errores no interrumpen las notificaciones.
        """
        if not self.gcal_service:
            return
        try:
            from database import ArtistTrackerDatabase
            db = ArtistTrackerDatabase(self.db_path)
            gcal_users = db.get_users_with_gcal_auto_push()
            user_gcal = next((u for u in gcal_users if u['user_id'] == user_id), None)
            if not user_gcal:
                return

            token_data = user_gcal['token_data']
            calendar_id = user_gcal['calendar_id']
            svc = self.gcal_service
            loop = asyncio.get_event_loop()

            if concerts and user_gcal.get('gcal_auto_concerts'):
                new_c, skip_c, err_c, token_data = await loop.run_in_executor(
                    None, lambda: svc.push_concerts(token_data, concerts, calendar_id)
                )
                logger.info(
                    f"[GCal auto-push] usuario {user_id}: conciertos "
                    f"nuevos={new_c} ya_existían={skip_c} errores={err_c}"
                )

            if releases and user_gcal.get('gcal_auto_releases'):
                new_r, skip_r, err_r, token_data = await loop.run_in_executor(
                    None,
                    lambda: svc.push_releases(token_data, releases, calendar_id, self.muspy_service)
                )
                logger.info(
                    f"[GCal auto-push] usuario {user_id}: lanzamientos "
                    f"nuevos={new_r} ya_existían={skip_r} errores={err_r}"
                )

            db.update_google_token(user_id, token_data)

        except Exception as e:
            logger.error(f"Error en _push_gcal_for_user (usuario {user_id}): {e}")

    # ─── Auto-push a Radicale ────────────────────────────────────────────────

    async def _push_radicale_for_user(self, user_id: int, concerts: List[Dict], releases: List[Dict]):
        """
        Empuja conciertos y lanzamientos a Radicale para usuarios con auto_push activo.
        Opera en background — los errores no interrumpen las notificaciones.
        El UID del evento es determinista, así que subir el mismo concierto dos veces
        solo actualiza el evento existente (PUT idempotente en CalDAV).
        """
        try:
            from database import ArtistTrackerDatabase
            db = ArtistTrackerDatabase(self.db_path)
            rad_users = db.get_users_with_radicale_auto_push()
            user_rad = next((u for u in rad_users if u['user_id'] == user_id), None)
            if not user_rad:
                return

            from apis.radicale import RadicaleClient
            client = RadicaleClient(
                url=user_rad['radicale_url'],
                username=user_rad['radicale_username'],
                password=user_rad['radicale_password'],
                calendar=user_rad['radicale_calendar'],
            )

            loop = asyncio.get_event_loop()

            if concerts and user_rad.get('radicale_auto_concerts'):
                pushed_c, errors_c, _ = await loop.run_in_executor(
                    None, lambda: client.push_events_bulk(concerts, event_type='concert')
                )
                logger.info(
                    f"[Radicale auto-push] usuario {user_id}: conciertos "
                    f"subidos={pushed_c} errores={errors_c}"
                )

            if releases and user_rad.get('radicale_auto_releases'):
                pushed_r, errors_r, _ = await loop.run_in_executor(
                    None, lambda: client.push_events_bulk(releases, event_type='release')
                )
                logger.info(
                    f"[Radicale auto-push] usuario {user_id}: lanzamientos "
                    f"subidos={pushed_r} errores={errors_r}"
                )

        except Exception as e:
            logger.error(f"Error en _push_radicale_for_user (usuario {user_id}): {e}")

    # ─── Notificación de día de lanzamiento ────────────────────────────────────

    async def _check_release_day_notifications(self, current_time: str):
        """
        Envía una notificación a cada usuario cuyo lanzamiento sale HOY,
        cuando la hora actual coincide con su hora de notificación configurada.
        """
        from database import ArtistTrackerDatabase
        db = ArtistTrackerDatabase(self.db_path)

        try:
            today_releases = db.get_users_with_release_today(current_time)
        except Exception as e:
            logger.error(f"Error obteniendo releases de hoy: {e}")
            return

        for row in today_releases:
            user_id = row['user_id']
            release_id = row['release_id']
            key = (user_id, release_id)

            if key in self._release_day_notified_today:
                continue

            try:
                artist = _esc(row['artist_name'])
                title = _esc(row['release_title'])
                rel_type = row.get('release_type') or 'Release'
                yt_url = row.get('yt_url') or ''

                lines = [
                    f"🎉 *¡Hoy sale!* — {artist}",
                    f"💿 *{title}* [{rel_type}]",
                ]
                if yt_url:
                    lines.append(f"🎬 [Ver en YouTube]({yt_url})")
                else:
                    lines.append("🎬 _Sin enlace de vídeo disponible_")

                lines.append("\n_Usa /new\\_albums para ver todos los lanzamientos recientes_")

                await self.send_message(row['chat_id'], '\n'.join(lines))
                db.mark_release_notified(user_id, release_id)
                self._release_day_notified_today.add(key)
                logger.info(f"Release-day notification enviada a usuario {user_id} para release {release_id}")

            except Exception as e:
                logger.error(f"Error enviando release-day notification a usuario {user_id}: {e}")

    # ─── Bucle principal ──────────────────────────────────────────────────────

    async def run(self):
        """
        Bucle principal. Cada minuto:
        - Comprueba si toca la BÚSQUEDA (hora_notificación - 2h) → fase 1
        - Comprueba si toca la NOTIFICACIÓN → fase 2
        Solo actúa con usuarios que tienen notificaciones habilitadas.
        No repite ninguna fase más de una vez por semana por usuario.
        """
        logger.info("🚀 Servicio de notificaciones semanales iniciado")
        _last_cleanup_date = ''

        while True:
            now = datetime.now()
            current_day = now.weekday()   # 0=lunes … 6=domingo
            current_time = now.strftime('%H:%M')
            current_week = now.strftime('%Y-W%W')
            today_str = now.strftime('%Y-%m-%d')

            # ── Limpieza diaria y reseteo de notificaciones de día-de-lanzamiento ──
            if today_str != _last_cleanup_date:
                self._release_day_notified_today.clear()
                try:
                    from database import ArtistTrackerDatabase
                    _db = ArtistTrackerDatabase(self.db_path)
                    _db.cleanup_expired_releases()
                    from apis import mb_pendientes
                    mb_pendientes.encolar_sin_mbid(self.db_path)
                    removed = _db.deduplicate_concerts()
                    if removed:
                        logger.info(f"Limpieza diaria: {removed} conciertos duplicados eliminados")
                except Exception as e:
                    logger.warning(f"Error en limpieza diaria: {e}")
                _last_cleanup_date = today_str

            # ── Fase 1: búsqueda 2 horas antes ──────────────────────────────
            search_users = self._users_for_search_phase(current_day, current_time)
            for user in search_users:
                uid = user['id']
                if self._last_searched_week.get(uid) == current_week:
                    continue
                try:
                    await self.search_for_user(user)
                    self._last_searched_week[uid] = current_week
                except Exception as e:
                    logger.error(f"Error en búsqueda para usuario {uid}: {e}")

            # ── Fase 2: notificación semanal ─────────────────────────────────
            notify_users = self.get_users_for_time(current_day, current_time)
            for user in notify_users:
                uid = user['id']
                if self._last_notified_week.get(uid) == current_week:
                    continue
                try:
                    await self.process_user(user)
                    self._last_notified_week[uid] = current_week
                except Exception as e:
                    logger.error(f"Error procesando usuario {uid}: {e}")

            # ── Fase 3: notificación de día de lanzamiento (diaria) ──────────
            await self._check_release_day_notifications(current_time)

            await asyncio.sleep(60 - datetime.now().second)

    def _users_for_search_phase(self, current_day: int, current_time: str) -> List[Dict]:
        """
        Devuelve los usuarios cuya hora de notificación menos 2 horas coincide
        con current_day y current_time.
        """
        try:
            search_dt = datetime.strptime(current_time, '%H:%M') + timedelta(hours=2)
            # Si pasar las 24h, el día de búsqueda es el anterior al de notificación
            notif_day = current_day
            notif_time = search_dt.strftime('%H:%M')
            # Si la suma supera el día, ajustar
            if search_dt.day != datetime.strptime(current_time, '%H:%M').day:
                notif_day = (current_day + 1) % 7
        except Exception:
            return []

        return self.get_users_for_time(notif_day, notif_time)


# ─── Utilidades ──────────────────────────────────────────────────────────────

def _make_hash(concert: Dict) -> str:
    from database import make_concert_hash
    artist = concert.get('artist_name') or concert.get('artist', '')
    return make_concert_hash(artist, concert.get('venue', ''), concert.get('date', ''))


def _esc(text: str) -> str:
    return str(text).replace('*', '\\*').replace('_', '\\_').replace('`', '\\`').replace('[', '\\[')


def _split_message(message: str, max_length: int = 4000) -> List[str]:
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


# ─── Entrypoint ───────────────────────────────────────────────────────────────

def main():
    try:
        from sopsdotenv import load_dotenv  # .env en claro o cifrado con sops
    except ImportError:
        from dotenv import load_dotenv
    load_dotenv()

    db_path = os.environ.get("DB_PATH", "artist_tracker.db")
    token = os.environ.get("TELEGRAM_BOT_CONCIERTOS") or os.environ.get("TELEGRAM_BOT_TOKEN")

    if not token:
        logger.error("TELEGRAM_BOT_CONCIERTOS no configurado")
        return

    service = WeeklyNotificationService(db_path=db_path, telegram_token=token)
    asyncio.run(service.run())


if __name__ == "__main__":
    main()
