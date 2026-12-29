"""
«Listas conocidas»: éxitos, premios y estilos para empezar a seguir artistas de golpe.

Los datos salen de guia/data/listas.json (los crea tools/crear_listas.py) y los comparte la guía,
que enlaza a cada lista con t.me/<bot>?start=lista_<id>. No se añade nada hasta confirmar.
"""

import asyncio
import html
import json
import logging
from pathlib import Path
from typing import Dict, List, Set

from telegram import InlineKeyboardButton, InlineKeyboardMarkup
from telegram.error import BadRequest

import admin_notify
from apis.agenda import normalize_name

logger = logging.getLogger(__name__)

ARCHIVO = Path(__file__).resolve().parent.parent / 'guia' / 'data' / 'listas.json'
POR_PAGINA = 10


def cargar(path: Path = ARCHIVO) -> Dict:
    try:
        return json.loads(path.read_text(encoding='utf-8'))
    except (OSError, ValueError) as e:
        logger.error(f"Listas conocidas no disponibles: {type(e).__name__}")
        return {'grupos': []}


def _boton(texto: str, accion: str) -> InlineKeyboardButton:
    return InlineKeyboardButton(texto, callback_data=f'lista_{accion}')


class ListasHandlers:

    def __init__(self, db, get_user, datos: Dict = None):
        self.db = db
        self.get_user = get_user
        self.grupos = {g['id']: g for g in (datos or cargar())['grupos']}
        self.listas = {l['id']: {**l, 'grupo': g['id']} for g in self.grupos.values() for l in g['listas']}

    # ─── Pantallas ───────────────────────────────────────────────────────────

    def menu(self):
        if not self.grupos:
            return '❌ Ahora mismo no hay listas disponibles.', [[_volver()]]
        return ('⭐ <b>Listas conocidas</b>\n'
                'Elige una y revisa sus artistas. No se añade ninguno hasta que confirmes.',
                [[_boton(g['nombre'], f"g_{g['id']}")] for g in self.grupos.values()] + [[_volver()]])

    def grupo(self, group_id: str):
        group = self.grupos[group_id]
        buttons = [_boton(l['nombre'], f"v_{l['id']}_0") for l in group['listas']]
        wide = 1 if max(len(l['nombre']) for l in group['listas']) > 22 else 2
        rows = [buttons[i:i + wide] for i in range(0, len(buttons), wide)]
        return f"⭐ <b>{html.escape(group['nombre'])}</b>\n¿Cuál quieres ver?", rows + [[_boton('⬅️ Volver', 'm')]]

    def lista(self, context, user: Dict, list_id: str, page: int):
        lst, new = self.listas[list_id], self._nuevos(user, list_id)
        followed = len(lst['artistas']) - len(new)
        back = _boton('⬅️ Otras listas', f"g_{lst['grupo']}")
        text = [f"⭐ <b>{html.escape(lst['nombre'])}</b>", f"<i>Fuente: {html.escape(lst['fuente'])}</i>"]
        if not new:
            return '\n'.join(text + ['', '✅ Ya sigues a todos los de esta lista.']), [[back]]
        out = self._quitados(context, list_id)
        ended = [i for i in new if lst['artistas'][i].get('fin')]
        chosen = [i for i in new if i not in out]
        if followed:
            text.append(f'Ya sigues a {followed} de esta lista: no salen aquí.')
        text += ['', 'Pulsa un nombre para quitarlo o volver a ponerlo.']
        if ended or lst['antigua']:
            text += ['', '🕯️ = separado o fallecido. Puede que te sigan llegando avisos de sus remasters y '
                         'reediciones. Las marcas no son exactas: puede faltar alguna, o que un grupo haya vuelto.']

        pages = (len(new) - 1) // POR_PAGINA + 1
        page = max(0, min(page, pages - 1))
        rows = []
        for i in new[page * POR_PAGINA:(page + 1) * POR_PAGINA]:
            artist = lst['artistas'][i]
            mark = '⬜' if i in out else '✅'
            end = f" 🕯️ {artist['fin']}" if artist.get('fin') else ''
            rows.append([_boton(f"{mark} {artist['nombre'][:40]}{end}", f't_{list_id}_{i}_{page}')])
        if pages > 1:
            rows.append([_boton('◀️', f'v_{list_id}_{(page - 1) % pages}'),
                         _boton(f'{page + 1} de {pages}', f'v_{list_id}_{page}'),
                         _boton('▶️', f'v_{list_id}_{(page + 1) % pages}')])
        rows.append([_boton('⬜ Quitar todos' if chosen else '✅ Poner todos',
                            f"{'n' if chosen else 's'}_{list_id}_{page}")])
        if any(i not in out for i in ended):
            rows.append([_boton(f'🕯️ Quitar separados y fallecidos ({len(ended)})', f'e_{list_id}_{page}')])
        if chosen:
            rows.append([_boton(f"➕ Seguir a {'este artista' if len(chosen) == 1 else f'estos {len(chosen)}'}",
                                f'ok_{list_id}')])
        return '\n'.join(text), rows + [[back]]

    # ─── Selección ───────────────────────────────────────────────────────────

    def _nuevos(self, user: Dict, list_id: str) -> List[int]:
        """Posiciones de los artistas de la lista que el usuario aún no sigue."""
        followed = self.db.get_user_followed_artists(user['id'])
        mbids = {a.get('mbid') for a in followed}
        names = {normalize_name(a['name']) for a in followed if not a.get('mbid')}
        return [i for i, a in enumerate(self.listas[list_id]['artistas'])
                if a['mbid'] not in mbids and normalize_name(a['nombre']) not in names]

    @staticmethod
    def _quitados(context, list_id: str) -> Set[int]:
        return context.user_data.setdefault('listas_quitados', {}).setdefault(list_id, set())

    def _seguir(self, user_id: int, artists: List[Dict]) -> int:
        added = 0
        for a in artists:
            artist_id = self.db.create_artist_from_candidate(
                {'mbid': a['mbid'], 'name': a['nombre'], 'ended_year': a.get('fin')})
            added += bool(artist_id and self.db.add_followed_artist(user_id, artist_id))
        return added

    # ─── Entradas ────────────────────────────────────────────────────────────

    async def abrir(self, update, context, list_id: str) -> bool:
        """Desde un enlace de la guía (/start lista_<id>). False si la lista no existe."""
        user = self.get_user(update)
        if list_id not in self.listas or not user:
            return False
        text, rows = self.lista(context, user, list_id, 0)
        await update.message.reply_text(text, parse_mode='HTML', reply_markup=InlineKeyboardMarkup(rows))
        return True

    async def callback(self, update, context) -> None:
        query = update.callback_query
        await query.answer()
        user = self.get_user(update)
        action, *args = query.data.removeprefix('lista_').split('_')
        if not user:
            return
        if action == 'm' or not args or args[0] not in (self.grupos if action == 'g' else self.listas):
            screen = self.menu()   # también si la lista ya no existe
        elif action == 'g':
            screen = self.grupo(args[0])
        elif action == 'ok':
            await self._confirmar(query, context, user, args[0])
            return
        else:
            list_id, page = args[0], int(args[-1])
            out = self._quitados(context, list_id)
            artists = self.listas[list_id]['artistas']
            if action == 't':
                out ^= {int(args[1])}
            elif action == 'n':
                out |= set(range(len(artists)))
            elif action == 's':
                out.clear()
            elif action == 'e':
                out |= {i for i, a in enumerate(artists) if a.get('fin')}
            screen = self.lista(context, user, list_id, page)
        await _pintar(query, *screen)

    async def _confirmar(self, query, context, user: Dict, list_id: str) -> None:
        lst, out = self.listas[list_id], self._quitados(context, list_id)
        chosen = [lst['artistas'][i] for i in self._nuevos(user, list_id) if i not in out]
        added = await asyncio.to_thread(self._seguir, user['id'], chosen)
        context.user_data['listas_quitados'].pop(list_id, None)
        await _pintar(query, f"✅ Ahora sigues a {added} artistas más de <b>{html.escape(lst['nombre'])}</b>.\n\n"
                             'Para dejar de seguir a alguno, usa /remove.',
                      [[InlineKeyboardButton('🎤 Ver sus conciertos', callback_data='menu_show')],
                       [_boton('⭐ Más listas', 'm')],
                       [InlineKeyboardButton('🎵 Mis artistas', callback_data='menu_ver_artistas')]])
        if added:
            await admin_notify.notify_async('carga_masiva', f"{added} artistas añadidos desde la lista {lst['nombre']}",
                                            username=user.get('username', ''))


def _volver() -> InlineKeyboardButton:
    return InlineKeyboardButton('⬅️ Volver', callback_data='menu_ver_artistas')


async def _pintar(query, text: str, rows) -> None:
    try:
        await query.edit_message_text(text, parse_mode='HTML', reply_markup=InlineKeyboardMarkup(rows))
    except BadRequest as e:   # segunda pulsación del mismo botón
        if 'not modified' not in str(e).lower():
            raise
