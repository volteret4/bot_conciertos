# Instalación

[Inicio](../README.md) · **Instalación** · [Uso](USO.md) · [Extras](EXTRAS.md)

Esta página es para montar tu propio bot. Si solo quieres usar uno que ya funciona, ve a [Uso](USO.md).

- [Qué necesitas](#qué-necesitas)
- [Configuración](#configuración)
- [Con Docker Compose](#con-docker-compose)
- [Sin Docker](#sin-docker)
- [Correos de Bandsintown](#correos-de-bandsintown)
- [Trabajos programados](#trabajos-programados)
- [Fuentes de conciertos](#fuentes-de-conciertos)
- [Estructura del proyecto](#estructura-del-proyecto)

## Qué necesitas

- Un bot creado con [@BotFather](https://t.me/BotFather), que te da su token.
- Una API key de [Ticketmaster](https://developer.ticketmaster.com/).
- Docker, o Python 3.10 o posterior.
- *(Opcional)* Credenciales OAuth2 de Google, para Google Calendar.

Cada usuario conecta después sus propias cuentas (Muspy, Songkick, Radicale…) desde el chat.

## Configuración

```bash
git clone https://github.com/volteret4/bot_conciertos.git && cd bot_conciertos && cp .env.example .env
```

Rellena al menos estas líneas de `.env`:

```env
TELEGRAM_BOT_CONCIERTOS=<token del bot>
TICKETMASTER_API_KEY=<api key>

# Consultar MusicBrainz directamente
MB_BASE_URL=https://musicbrainz.org/ws/2
MB_PROXY=musicbrainz.org
```

Las dos últimas hacen falta porque, sin ellas, el bot busca un proxy de MusicBrainz en el mismo equipo
(`127.0.0.1:8800`). Si MusicBrainz no responde a tiempo, el artista se añade igualmente y sus datos se
completan más tarde.

Variables opcionales más útiles (están todas en `.env.example`):

| Variable | Para qué |
|---|---|
| `COUNTRY_CITY_API_KEY` | Elegir varios países por usuario |
| `GOOGLE_CLIENT_ID`, `GOOGLE_CLIENT_SECRET` | Google Calendar |
| `ADMIN_BOT_TOKEN`, `ADMIN_CHAT_ID` | Recibir avisos de administración en otro bot |
| `AGENDA_MOTORES` | Elegir [las fuentes de conciertos](#fuentes-de-conciertos) |

## Con Docker Compose

```bash
docker compose up -d --build
```

Arranca el bot, su web (puerto 8747) y los [trabajos programados](#trabajos-programados). La base de
datos y las cachés se quedan en esta misma carpeta, fuera de git.

## Sin Docker

```bash
python3 -m venv venv && venv/bin/pip install -r requirements.txt && venv/bin/python telegram_bot.py
```

Basta con ese proceso: también envía los resúmenes y los avisos. **No lances `notifications.py` a la
vez**, porque los mensajes llegarían duplicados.

Para que arranque solo, usa `bot_conciertos.service`. Cambia antes el usuario y las rutas:

```bash
sudo cp bot_conciertos.service /etc/systemd/system/ && sudo systemctl daemon-reload && sudo systemctl enable --now bot_conciertos
```

## Correos de Bandsintown

El bot lee **un único buzón**, el configurado en `.env`, y avisa por el **bot de administración**.
Los demás usuarios no pueden conectar su correo.

1. Rellena en `.env`: `IMAP_SERVER`, `IMAP_PORT`, `IMAP_EMAIL`, `IMAP_PASSWORD`, `ADMIN_BOT_TOKEN` y
   `ADMIN_CHAT_ID`. Para guardarlos además en un calendario, las cuatro variables `RADICALE_*`.
2. En Bandsintown, sigue a tus artistas y activa los avisos por correo a esa dirección.
3. Comprueba que funciona, sin enviar ni marcar nada:

```bash
docker compose exec bot-conciertos python email_concerts.py --dry-run
```

Se revisa cada 2 horas. Solo cuentan los correos sin leer de la bandeja de entrada cuyo remitente sea
Bandsintown: un reenvío manual no sirve, porque cambia el remitente.

Dice y Resident Advisor también mandan avisos por correo, pero **el bot aún no los lee**.
Para añadir uno hace falta un correo real de muestra (ver `SOURCE_PARSERS` en `email_concerts.py`).

## Trabajos programados

El `docker-compose.yml` trae su propia [Ofelia](https://github.com/mcuadros/ofelia), que lanza dentro del contenedor los mismos trabajos y a las mismas horas que en tumtumpa (formato con segundos: `seg min hora día mes día-semana`, hora de `TZ`, por defecto Europe/Madrid):

| Trabajo | Cuándo | Qué lanza |
|---|---|---|
| `bot-conciertos-email-scan` | `0 0 */2 * * *` | `python3 email_concerts.py` |

Para cambiar una hora, edita su etiqueta `ofelia.job-exec.<trabajo>.schedule` en `docker-compose.yml` y vuelve a hacer `docker compose up -d`. Para lanzarlo a mano: `docker compose exec <servicio> <orden>`. Para no tener actualizaciones automáticas: `docker compose stop ofelia`.

Esta Ofelia solo ve los contenedores de este repo (etiqueta `tumtumpa.ofelia`), así que puedes tener varios módulos instalados por separado sin que se pisen. Necesita el socket de Docker en solo lectura.

## Fuentes de conciertos

- `AGENDA_MOTORES` en `.env` elige los motores. Por defecto, todos:
  `ticketmaster,ra,conciertosclub,escenaensevilla`. Los cambios se aplican al recrear el contenedor.
- Conciertos.Club y EscenaenSevilla solo admiten uso personal no comercial.
- `tools/probar_fuentes.sh` comprueba si las webs descartadas responden desde tu conexión.
- Cómo añadir un motor: [CLAUDE.md](../CLAUDE.md), apartado «Motores de conciertos».

## Estructura del proyecto

```
telegram_bot.py       # Punto de entrada; registra handlers y arranca el polling
notifications.py      # Resúmenes y avisos; lo arranca telegram_bot.py
horario.py            # Hora local del país de cada usuario
database.py           # SQLite con ArtistTrackerDatabase + wrapper thread-safe
concert_search.py     # Búsqueda en Ticketmaster y deduplicación
user_services.py      # Inicialización de servicios por usuario
config.py             # Constantes y configuración global
apis/
  ticketmaster.py     # Cliente Ticketmaster con caché JSON de 24h
  agenda.py           # Agendas por país: Ticketmaster, Resident Advisor, Conciertos.Club y EscenaenSevilla
  muspy_service.py    # Cliente REST de Muspy
  radicale.py         # Cliente CalDAV (WebDAV PUT/PROPFIND)
  google_calendar.py  # Integración Google Calendar via OAuth2
  songkick.py         # Lee el calendario público de Songkick
  listenbrainz.py     # Importar los artistas más escuchados
  mb_artist_info.py   # Lookup MusicBrainz con caché de 30 días
  youtube_search.py   # Búsqueda de vídeos en YouTube
handlers/
  artist_handlers.py  # Handlers de /addartist, /listartists, etc.
  calendar_handlers.py# Handler de /cal (ICS + Radicale + Google Cal)
  muspy_handlers.py   # ConversationHandler para login de Muspy
```

## Caché

Los datos se cachean en `./cache/` para evitar llamadas innecesarias a las APIs:

- `cache/ticketmaster/` — por artista y país, TTL de 24 horas
- MusicBrainz — archivo JSON único, TTL de 30 días
