# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

**tumtumpá** is a Telegram bot for tracking concerts and album releases for favourite artists. It integrates Ticketmaster (concerts), Muspy (album releases), Last.fm (artist metadata enrichment), and MusicBrainz (artist MBID lookup). Users can push their calendar events to a Radicale CalDAV server.

## Running

```bash
python telegram_bot.py      # Bot + notificaciones (no lances notifications.py a la vez: duplica avisos)
```

Required `.env` variables: `TELEGRAM_BOT_CONCIERTOS`, `TICKETMASTER_API_KEY`, `COUNTRY_CITY_API_KEY` (optional, solo añade ciudades; los países van en `apis/paises.py`).

`telegram_bot.py` arranca también el servicio de notificaciones, así que basta con `bot_conciertos.service`.

## Architecture

Un proceso con dos partes (la segunda la arranca la primera):

1. **`telegram_bot.py`** — Main entry point. Registers all Telegram command handlers and runs the async polling loop (up to 256 concurrent updates).

2. **`notifications.py`** — Weekly scheduler, lanzado como tarea asyncio por `telegram_bot.py`. Every minute checks if any user's configured day+time matches. When it does, searches Ticketmaster for their artists (per country), fetches Muspy releases (next 90 days), and sends one summary message.

### Key Modules

| Module | Role |
|--------|------|
| `database.py` | SQLite via `ArtistTrackerDatabase`, wrapped in `DatabaseConcurrentWrapper` for thread safety. Holds users, artists, concerts, notifications_sent, muspy creds, Radicale config. |
| `concert_search.py` | Async Ticketmaster searches per country, deduplication, DB persistence. |
| `user_services.py` | Singleton initializers for Ticketmaster, ListenBrainz, and country services. `UserServices` class for per-user config. |
| `apis/ticketmaster.py` | Concert search with 24h file-based JSON cache in `./cache/ticketmaster/`. |
| `handlers/listas_handlers.py` | «Listas conocidas» (`/listas`, `/artistas`, fin del setup y `?start=lista_<id>`). Datos en `guia/data/listas.json`, que también usa la guía; se regeneran con `tools/crear_listas.py`. |
| `apis/ra_export.py` | Artistas del CSV de datos personales de ra.co (`/cargar_txt`). Trae datos privados: solo se lee «Favourite Djs». |
| `apis/agenda.py` | Agendas completas por país (Ticketmaster y Resident Advisor), 24h de caché en `./cache/agenda/`; los artistas se cruzan en local. |
| `apis/muspy_service.py` | Muspy REST API client (artist list, releases, sync). Basic HTTP auth. |
| `apis/radicale.py` | CalDAV client for Radicale. `RadicaleClient` pushes ICS events via HTTP PUT. `push_events_bulk()` for batch upload. |
| `apis/listenbrainz.py` | Artistas más escuchados de un usuario (`/listenbrainz`, alias `/lastfm`). API pública sin clave; tarda unos 8 s. |
| `apis/mb_artist_info.py` | MusicBrainz artist lookup and metadata (MBID, formed year, etc.). 30-day persistent JSON cache. |
| `handlers/muspy_handlers.py` | Muspy login ConversationHandler (3-step: email → password → userid) and Muspy panel callbacks. |
| `handlers/calendar_handlers.py` | `/cal` command: generates ICS files for concerts and releases, and pushes events to Radicale via `RadicaleClient`. |

### User Flow

```
/adduser          → register
/addartist name   → MusicBrainz lookup → save artist with MBID
/muspy            → connect Muspy account → import/export artists
/country          → configure countries for concert filtering
/notify HH:MM     → set weekly notification time
/notify day N     → set notification day (1=Mon … 7=Sun; en la BD, 0-6)
/radicale         → configure Radicale CalDAV server (URL, user, pass, calendar)
/cal              → download ICS or push to Radicale
```

### Weekly Notification Logic (`notifications.py`)

- Runs as a loop sleeping ~60s between iterations.
- La hora es la local del país del usuario (`horario.py`; sin país, España). Se comprueba el intervalo
  desde la vuelta anterior, no el minuto exacto, para no perder avisos si una búsqueda se alarga.
- When a user is due → `process_user()`:
  1. Fetch followed artists from DB.
  2. Search Ticketmaster per artist × per configured country.
  3. Fetch Muspy releases for next 90 days (if Muspy configured).
  4. Send one Markdown summary message.

### Motores de conciertos (`apis/agenda.py`)

Cada búsqueda une `TicketmasterService` (por artista) con `AgendaService`, que
descarga la agenda entera de cada país una vez al día y busca en ella. Seguir
más artistas no cuesta más peticiones.

- Motor nuevo: clase con `name` y `fetch(country_code)` que devuelva conciertos
  con `performers` (lista de nombres), y añadirla en `build_agenda()`.
- `AGENDA_MOTORES=ticketmaster,ra,conciertosclub,escenaensevilla` (por defecto, todos) elige los motores.
- Conciertos.Club (solo ES): la portada trae en `window.CONCIERTOS_DATA` los próximos
  ~3 meses de toda España, salas pequeñas incluidas. Una petición al día. Su aviso legal
  solo admite uso personal no comercial.
- EscenaenSevilla (solo ES): Sevilla, que no sale en la anterior. Misma empresa y mismo
  aviso legal. En eventos de varios días, `startDate` es el estreno: la fecha va en la URL.
- `tools/probar_fuentes.sh`: comprueba si las webs descartadas responden desde esta conexión.
- Los nombres se comparan con `normalize_name()` (sin acentos ni puntuación).
- RA usa el GraphQL de su web, sin documentar: puede cambiar. Si una descarga
  falla se usa la última agenda (hasta 7 días) y se reintenta pasada 1 h.
- RA no da MBID, así que puede colarse un DJ homónimo («Santana»). Por eso los
  mensajes indican la fuente cuando no es Ticketmaster.
- Ticketmaster no pagina más allá de 1000 resultados: se parte por fechas. Con
  más de 60 peticiones (US) se renuncia a la agenda y queda la búsqueda por artista.
- Descartados (dic. 2026): Bandsintown (403, solo da acceso a artistas),
  Songkick y Last.fm (bloquean bots), Wegow (sus páginas no traen los
  conciertos), agenda de datos abiertos de Madrid (sin coincidencias), La Ganzúa
  y Dice (su robots.txt veta a los bots de IA).

Tests sin red: `python -m unittest discover tests`.

### Last.fm

Desde dic. 2026 su API solo sirve para enviar scrobbles. La importación usa ListenBrainz y la
ficha de `/info`, `lastfm-compat` (`LASTFM_API_URL`). La tabla `user_lastfm`, los callbacks y los
campos conservan el nombre; `user_lastfm.servicio` distingue los usuarios antiguos de Last.fm,
que no se reutilizan porque en ListenBrainz el mismo nombre puede ser de otra persona.

### Songkick (por usuario)

`apis/songkick.py` lee `calendars.ics?filter=tracked_artist` (sin el filtro da «Your Plans», los
conciertos marcados). Solo trae las ciudades de la cuenta y su CDN lo guarda 6 h. `users.songkick_user` guarda el usuario. Se une al resumen semanal en
`process_user` sin guardarse en `concerts`, que es común a todos los usuarios. Songkick veta a
ClaudeBot: no rastrear su web, solo este calendario, que su robots.txt permite.

### MusicBrainz sin esperas

Al añadir un artista: 1) índice local de mb_proxy (`/local/artist?local_only=1`, no gasta
llamada); 2) una sola búsqueda en MusicBrainz, `MB_ESPERA` s como mucho (20); 3) si no
contesta, se guarda por nombre, que basta para los conciertos. MBID, país y años los
completa `apis/mb_pendientes.py` en segundo plano, y los que sigan sin MBID se reintentan
cada lunes. Sin MBID no se pueden sincronizar con Muspy: **Enviar a Muspy** los busca en ese momento.

**Enviar a Muspy** lee antes la lista de Muspy (una petición la da entera) y solo envía lo que falta, así que
no hay recuento propio: también escriben allí artist-sync, tumtumpa-flow y los scripts de discos_nuevos.
El MBID va en la dirección (`PUT /artists/<userid>/<mbid>`); en los datos, Muspy da 400 y no añade nada.
Muspy pregunta a MusicBrainz por los artistas que nadie sigue allí: su 404 es «MusicBrainz no contesta
ahora», no «no existe» (eso es el 400). Por eso el envío insiste unas horas (`RETRY_MINUTES`) y se apunta en
`muspy_envios`, para seguir tras un reinicio. Los MBID que faltan se copian antes de la lista de Muspy.

### Muspy

`/releases/<userid>` da 40 por defecto (100 máximo), de más nuevo a más viejo: hay que
paginar o faltan los más próximos. El resumen semanal avisa si la cuenta no está conectada
o si Muspy falla.

`add_user` no debe volver a usar `INSERT OR REPLACE`: borra la fila del usuario y con ella
Muspy, países y artistas seguidos.

### Database Schema (key tables)

- `users`: id, chat_id, notification_time, notification_day (0-6), notification_enabled, country_filter, muspy_email/password/userid, radicale_url/username/password/calendar
- `artists`: id, name, mbid, country, formed_year, ...
- `user_followed_artists`: user_id, artist_id, muspy (bool)
- `concerts`: artist_name, venue, city, country, date, time, url, source, concert_hash (MD5 dedup key)
- `muspy_artists_cache`: per-user Muspy artist cache

### Radicale Integration

`apis/radicale.py` → `RadicaleClient` uses HTTP Basic Auth + `PROPFIND`/`PUT` (WebDAV).
`test_connection()` sends a `PROPFIND` to the calendar URL.
`push_events_bulk(events, event_type)` generates individual VCALENDAR/VEVENT ICS strings and PUTs each one.
Calendar URL format: `{base_url}/{username}/{calendar}/`.

### Caching

File-based JSON cache in `./cache/`:
- `ticketmaster/`: per-artist per-country, 24h TTL
- MusicBrainz: single persistent JSON file, 30-day TTL

## `email_concerts.py` — conciertos por correo (Bandsintown/Dice.fm/RA)

Tercer proceso independiente (además de `telegram_bot.py`/`notifications.py`),
pensado para ejecutarse periódicamente vía Ofelia. Revisa el `INBOX` del
mismo buzón de disroot que usa `bandcamp_imap`/`discogs_wantlist_notifier`
en busca de correos de notificación de conciertos de artistas seguidos, y
por cada uno nuevo (`UNSEEN`):

1. Envía un aviso por Telegram vía `admin_notify.notify()` (el bot admin ya
   configurado en este mismo `.env` — no el bot de usuarios del propio
   `telegram_bot.py`).
2. Si el evento tiene recinto físico (no es un livestream/anuncio), lo sube
   al calendario "conciertos" de Radicale con `RadicaleClient.push_events_bulk()`
   — el mismo mecanismo que usa `/cal` para Ticketmaster, pero con
   credenciales propias en `.env` (`RADICALE_URL`/`RADICALE_USERNAME`/
   `RADICALE_PASSWORD`/`RADICALE_CALENDAR`), no las de la tabla `users`
   (que a día de escribir esto no tiene ningún usuario con Radicale
   configurado vía `/radicale`).
3. Marca el correo como leído — única deduplicación, igual que
   `discogs_wantlist_notifier`.

**Solo Bandsintown está implementado** (`apis/bandsintown_email_parser.py`).
Dice.fm y Resident Advisor no están enganchados: a fecha de creación de
este script, el buzón no tiene ningún correo de notificación de conciertos
de ninguno de los dos (0 de Dice.fm, y el único de RA es un aviso de login,
no de concierto) — sin una muestra real de HTML no hay nada que parsear.
Cuando lleguen correos reales de esas fuentes, añadir su parser a
`SOURCE_PARSERS` en `email_concerts.py` siguiendo el mismo patrón que
Bandsintown (devolver un dict con `artist`, `raw_date`, `raw_time`, `venue`,
`city`, `country`, `is_livestream`, `url`, `source`).

Variables de entorno adicionales (mismo `.env` del bot):
```
IMAP_SERVER=...
IMAP_PORT=993
IMAP_EMAIL=...
IMAP_PASSWORD=...
RADICALE_URL=...
RADICALE_USERNAME=...
RADICALE_PASSWORD=...
RADICALE_CALENDAR=...   # UUID del calendario "conciertos", no el nombre
```
Si `RADICALE_PASSWORD` (o cualquiera de las otras tres) no está configurada,
el push a Radicale se omite con un aviso en el log, pero el correo se sigue
marcando como leído y el aviso de Telegram se envía igual — el fallo de
Radicale nunca bloquea la notificación.

**IMAP inestable:** el IMAP de disroot da timeouts de vez en cuando. La
conexión y el LOGIN se reintentan (`IMAP_REINTENTOS`=3, cada `IMAP_ESPERA`=20 s,
`IMAP_TIMEOUT`=30 s por intento). Si no responde, el script sale con código 0
y cuenta la pasada fallida en `cache/email_imap_fallos`; solo cuando lleva
`IMAP_MAX_FALLOS` (6, unas 12 h) seguidas sale con código 1 y ofelia-avisos
avisa. Como solo se procesan correos UNSEEN, una pasada perdida no pierde
nada. Las credenciales rechazadas no se reintentan: fallan en el acto. Los
mensajes de reintento evitan «Error»/«Errno», que ofelia-avisos toma por
errores.

```bash
python email_concerts.py --dry-run   # imprime por stdout, no envía/marca nada
```

## Conciertos

- `concert_search.user_concerts` junta BD, agendas y Songkick. Lo usan `/show`, `/showartist`, `/search`, `/searchartist` y `/cal`. Hace red: llamarla con `asyncio.to_thread`.
- `guia/static/songkick/`: página aparte de la guía que crea audios mudos para importar artistas en Songkick, y `songkick_adb.py`, que hace lo mismo por USB. Los lectores de CSV vienen de `muspy_import`.

## Menús y comandos

- `handlers/menu_handlers.py`: `COMANDOS_VISIBLES` (lo único que sale al escribir `/`; `set_my_commands` lo envía al arrancar y sustituye a la lista de BotFather), los menús con botones y el texto de TODOS LOS COMANDOS.
- Un comando nuevo va como botón de un menú y en `TODOS`, no en `COMANDOS_VISIBLES`. Si necesita un dato, añádelo a `PREGUNTAS` y llama a `menu_handlers.preguntar`.
- `tests/test_menus.py` arranca el bot entero contra un Telegram simulado y pulsa todos los botones.

## Documentación

- `guia/`: guía para usuarios sin conocimientos técnicos (Hugo + Hextra). Se publica sola en https://volteret4.github.io/bot_conciertos/ al subir cambios. No poner ahí nada de instalación, claves ni cuentas de pago, ni el enlace o el nombre del bot, que no es público.
- `docs/`: páginas técnicas para quien monta su propio bot. `docs/FUENTES.md` solo redirige: su enlace se envió a los usuarios, no la borres.
