#!/usr/bin/env python3
"""
Menús con botones: los pocos comandos que se ven al escribir «/» agrupan a todos los demás.
Los comandos antiguos siguen funcionando; están en /help → TODOS LOS COMANDOS.
"""

import logging
from typing import Awaitable, Callable, Dict

from telegram import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.error import BadRequest

logger = logging.getLogger(__name__)

GUIA = 'https://volteret4.github.io/bot_conciertos/'

# Lo único que se ve al escribir «/». Se envía a Telegram al arrancar.
COMANDOS_VISIBLES = [
    BotCommand('conciertos', 'Buscar conciertos'),
    BotCommand('artistas', 'Ver, añadir, traer y enviar artistas'),
    BotCommand('muspy', 'Discos nuevos'),
    BotCommand('cal', 'Llevar conciertos y discos a tu calendario'),
    BotCommand('config', 'Avisos, países y cuentas'),
    BotCommand('help', 'Ayuda y todos los comandos'),
]

# Comandos que necesitan un dato: si falta, se pregunta y se espera la respuesta
PREGUNTAS = {
    'addartist': '➕ ¿A qué artista quieres seguir? Escribe su nombre.',
    'remove': '➖ ¿A qué artista quieres dejar de seguir? Escribe su nombre.',
    'searchartist': '🎤 ¿De qué artista busco conciertos? Escribe su nombre.',
    'showartist': '📋 ¿De qué artista quieres ver los conciertos? Escribe su nombre.',
    'songkick': ('🎸 Escribe tu nombre de usuario de Songkick, o pega la dirección de tu perfil. '
                 'No hace falta la contraseña.'),
    'addcountry': '🌍 ¿Qué país quieres añadir? Escribe su nombre.',
}

TODOS = """📋 <b>Todos los comandos</b>
Si a uno le falta un dato, te lo pregunto.

🎤 <b>Conciertos</b>
/conciertos: menú de conciertos
/show: ver los de tus artistas
/search: buscarlos a fondo, uno por uno
/searchartist: buscar los de un artista
/showartist: ver los de un artista
/songkick: conectar Songkick (<code>/songkick off</code> lo quita)

🎵 <b>Artistas</b>
/artistas: menú de artistas
/addartist: seguir a un artista
/remove: dejar de seguirlo
/list: ver tu lista
/info: ver la ficha de un artista
/listenbrainz: importar los que más escuchas
/listas: seguir listas conocidas (éxitos, premios, estilos, críticos)
/cargar_txt: importar una lista en un archivo, o el CSV de ra.co

💿 <b>Discos</b>
/muspy: ver los discos nuevos y conectar Muspy
/new_albums: últimos lanzamientos

🔔 <b>Avisos</b>
/notify: ver cómo los tienes
<code>/notify 20:30</code>: cambiar la hora
<code>/notify day 5</code>: cambiar el día (1 = lunes, 7 = domingo)
<code>/notify toggle</code>: activarlos o desactivarlos

🌍 <b>Países</b>
/mycountries: ver los tuyos
/addcountry: añadir uno
/removecountry: quitar uno
/country: quedarte solo con uno
/listcountries: ver todos

📅 <b>Calendario</b>
/cal: descargar o enviar los eventos
/gcal: Google Calendar
/radicale: servidor CalDAV

⚙️ <b>Ajustes</b>
/config: ver y cambiar tus ajustes
/setup: configurarlo todo paso a paso
/ticketmaster: usar tu propia clave de Ticketmaster
/help: ayuda"""


def _boton(texto: str, accion: str) -> InlineKeyboardButton:
    return InlineKeyboardButton(texto, callback_data=f'menu_{accion}')


def teclado_principal() -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([
        [_boton('🎤 Conciertos', 'ver_conciertos'), _boton('🎵 Mis artistas', 'ver_artistas')],
        [_boton('💿 Discos nuevos', 'muspy'), _boton('📅 Calendario', 'cal')],
        [_boton('⚙️ Ajustes', 'config'), InlineKeyboardButton('📖 Guía', url=GUIA)],
        [_boton('📋 TODOS LOS COMANDOS', 'todos')],
    ])


class UpdateDeBoton:
    """Un botón visto como si se hubiera escrito el comando: message es el mensaje del botón."""

    def __init__(self, update):
        self.callback_query = update.callback_query
        self.message = self.effective_message = update.callback_query.message
        self.effective_chat = update.effective_chat
        self.effective_user = update.effective_user


class MenuHandlers:

    def __init__(self, db, get_user: Callable, acciones: Dict[str, Callable[..., Awaitable]]):
        self.db = db
        self.get_user = get_user
        self.acciones = acciones   # nombre del comando → función (update, context)

    # ─── Menús ───────────────────────────────────────────────────────────────

    def _menu(self, nombre: str, user: Dict):
        if nombre == 'conciertos':
            return ('🎤 <b>Conciertos</b>\nLos de los artistas que sigues, en tus países.\n\n'
                    '<i>Buscar a fondo pregunta artista por artista: con muchos, tarda bastante.</i>', [
                [_boton('📋 Ver mis conciertos', 'show')],
                [_boton('🔍 Buscar a fondo', 'search')],
                [_boton('🎤 Buscar los de un artista', 'searchartist')],
                [_boton('🎸 Conciertos de Songkick', 'songkick')],
            ])
        if nombre == 'artistas':
            total = len(self.db.get_user_followed_artists(user['id']))
            return (f'🎵 <b>Mis artistas</b>\nSigues a {total}.', [
                [_boton('📋 Ver mi lista', 'list')],
                [_boton('➕ Añadir', 'addartist'), _boton('➖ Dejar de seguir', 'remove')],
                [InlineKeyboardButton('⭐ Listas conocidas', callback_data='lista_m')],
                [_boton('🔄 Traer o enviar artistas', 'ver_importar')],
            ])
        if nombre == 'importar':
            return ('🔄 <b>Traer o enviar artistas</b>\n'
                    'Para que el bot siga a los que tienes en otro sitio, o para llevar los del bot a Muspy.', [
                [_boton('📥 Traer de ListenBrainz', 'listenbrainz')],
                [InlineKeyboardButton('📥 Traer de Muspy', callback_data=f"muspy_import_artists_{user['id']}")],
                [_boton('📥 Traer de una lista o de ra.co', 'cargar_txt')],
                [InlineKeyboardButton('📤 Enviar a Muspy', callback_data=f"muspy_add_artists_{user['id']}")],
                [InlineKeyboardButton('🌐 Spotify, Last.fm, Discogs…', url=GUIA + 'artistas/')],
                [_boton('⬅️ Volver', 'ver_artistas')],
            ])
        cuentas = self.cuentas(user)
        return ('🔌 <b>Cuentas conectadas</b>\nTodas son opcionales. Pulsa una para conectarla o cambiarla.', [
            *([_boton(f"{'✅' if activa else '➕'} {texto}", accion)] for texto, accion, activa in cuentas),
            [InlineKeyboardButton('⬅️ Volver', callback_data=f"config_back_{user['id']}")],
        ])

    def cuentas(self, user: Dict):
        """[(nombre, comando, si está conectada)]"""
        uid = user['id']
        return [
            ('Muspy: discos nuevos', 'muspy', bool(self.db.get_muspy_credentials(uid))),
            ('Songkick: más conciertos', 'songkick', bool(user.get('songkick_user'))),
            ('ListenBrainz: importar artistas', 'listenbrainz', bool(self.db.get_user_lastfm(uid))),
            ('Google Calendar', 'gcal', bool(self.db.get_google_auth(uid))),
            ('Radicale (CalDAV)', 'radicale', bool(self.db.get_radicale_config(uid))),
        ]

    async def mostrar(self, update, nombre: str) -> None:
        user = self.get_user(update)
        if not user:
            await update.message.reply_text('❌ Error interno. Inténtalo de nuevo.')
            return
        texto, filas = self._menu(nombre, user)
        teclado = InlineKeyboardMarkup(filas)
        query = update.callback_query
        if query:
            try:
                await query.edit_message_text(texto, parse_mode='HTML', reply_markup=teclado)
            except BadRequest as e:   # segunda pulsación del mismo botón
                if 'not modified' not in str(e).lower():
                    raise
        else:
            await update.message.reply_text(texto, parse_mode='HTML', reply_markup=teclado)

    async def conciertos_command(self, update, context) -> None:
        await self.mostrar(update, 'conciertos')

    async def artistas_command(self, update, context) -> None:
        await self.mostrar(update, 'artistas')

    async def help_command(self, update, context) -> None:
        await update.message.reply_text(
            '👋 <b>¿Qué quieres hacer?</b>\n\n'
            'Sigue a tus artistas y cada semana te mandaré sus conciertos y discos nuevos.\n'
            'En la guía está todo explicado paso a paso.',
            parse_mode='HTML', reply_markup=teclado_principal())

    async def todos_command(self, update, context) -> None:
        await update.message.reply_text(TODOS, parse_mode='HTML')

    # ─── Preguntas ───────────────────────────────────────────────────────────

    async def preguntar(self, update, context, comando: str) -> None:
        context.user_data['menu_pregunta'] = comando
        await update.message.reply_text(
            PREGUNTAS[comando], reply_markup=InlineKeyboardMarkup([[_boton('❌ Cancelar', 'cancelar')]]))

    async def responder(self, update, context) -> bool:
        """Si se esperaba un dato, ejecuta el comando con él. False si no se esperaba nada."""
        comando = context.user_data.pop('menu_pregunta', None)
        if not comando:
            return False
        context.args = update.message.text.split()
        await self.acciones[comando](update, context)
        return True

    @staticmethod
    async def olvidar_pregunta(update, context) -> None:
        """Con cualquier comando o botón, lo que se estuviera esperando deja de esperarse."""
        if context.user_data:
            for clave in [k for k in context.user_data
                          if k.startswith('waiting_for_') or k in ('menu_pregunta', 'setup_awaiting_time')]:
                del context.user_data[clave]

    # ─── Botones ─────────────────────────────────────────────────────────────

    async def callback(self, update, context) -> None:
        query = update.callback_query
        await query.answer()
        accion = query.data.removeprefix('menu_')
        como_comando = UpdateDeBoton(update)
        if accion == 'cancelar':
            await query.edit_message_text('Cancelado.')
        elif accion == 'todos':
            await self.todos_command(como_comando, context)
        elif accion.startswith('ver_'):
            await self.mostrar(como_comando, accion.removeprefix('ver_'))
        elif accion in self.acciones:
            context.args = []
            await self.acciones[accion](como_comando, context)
        else:
            logger.warning(f'Botón de menú desconocido: {accion}')
