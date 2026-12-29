#!/usr/bin/env python3
"""
Handlers específicos para funcionalidades de Muspy
"""

import logging
import asyncio
import json
import time
from datetime import datetime, date
from typing import Dict, List, Optional
from telegram import Update, InlineKeyboardButton, InlineKeyboardMarkup
from telegram.error import BadRequest, TelegramError
from telegram.ext import ContextTypes, ConversationHandler

from apis import mb_pendientes

logger = logging.getLogger(__name__)

IDENTIFY_SECONDS = 1800  # tope para buscar los MBID que faltan al enviar a Muspy

# Estados para ConversationHandler
MUSPY_EMAIL, MUSPY_PASSWORD, MUSPY_USERID = range(3)

class MuspyHandlers:
    """Clase que contiene todos los handlers de Muspy"""

    def __init__(self, database, muspy_service):
        self.db = database
        self.muspy_service = muspy_service

        # Almacenamiento temporal por usuario
        self.user_artists_cache = {}
        self.user_releases_cache = {}  # Añadir caché para releases
        self._sending = set()  # usuarios con un envío a Muspy en marcha

    async def muspy_command(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Comando /muspy - Panel principal de configuración"""
        user_id = self._get_or_create_user_id(update)
        if not user_id:
            await update.message.reply_text(
                "❌ Primero debes registrarte con `/adduser <tu_nombre>`",
                parse_mode='Markdown'
            )
            return

        if self.db.get_muspy_credentials(user_id):
            text = "💿 *Discos nuevos (Muspy)*\n\nPara traer o enviar artistas, usa /artistas."
            keyboard = [
                [InlineKeyboardButton("💿 Nuevos lanzamientos", callback_data=f"muspy_releases_{user_id}")],
                [InlineKeyboardButton("👥 Artistas que sigo en Muspy", callback_data=f"muspy_artists_{user_id}")],
                [InlineKeyboardButton("⚙️ Cuenta de Muspy", callback_data=f"muspy_account_{user_id}")],
            ]
        else:
            text = ("💿 *Discos nuevos (Muspy)*\n\n"
                    "Conecta tu cuenta gratuita de muspy.com y te avisaré de los discos de tus artistas.")
            keyboard = [[self._login_button(user_id, "🔑 Conectar mi cuenta")]]
        await self._show(update, text, keyboard)

    @staticmethod
    def _login_button(user_id: int, text: str) -> InlineKeyboardButton:
        return InlineKeyboardButton(text, callback_data=f"muspy_login_{user_id}")

    @staticmethod
    def _back(user_id: int, to: str = None) -> InlineKeyboardMarkup:
        """Teclado con solo «Volver»: al panel de Muspy o al menú indicado."""
        return InlineKeyboardMarkup([[InlineKeyboardButton("⬅️ Volver", callback_data=to or f"muspy_menu_{user_id}")]])

    @staticmethod
    async def _show(update, text: str, keyboard: List) -> None:
        """Cambia el mensaje si se llega desde un botón; si no, envía uno nuevo."""
        query = getattr(update, 'callback_query', None)
        send = query.edit_message_text if query else update.message.reply_text
        try:
            await send(text, reply_markup=InlineKeyboardMarkup(keyboard), parse_mode='Markdown')
        except BadRequest as e:   # segunda pulsación del mismo botón
            if 'not modified' not in str(e).lower():
                raise

    async def _show_account(self, update, user_id: int) -> None:
        """Ver, cambiar o desconectar la cuenta"""
        credentials = self.db.get_muspy_credentials(user_id)
        if not credentials:
            await self._ask_login(update.callback_query, user_id)
            return
        await self._show(update, f"⚙️ *Cuenta de Muspy*\n\n📧 `{credentials[0]}`\n🆔 `{credentials[2]}`", [
            [self._login_button(user_id, "🔑 Cambiar de cuenta")],
            [InlineKeyboardButton("🗑️ Desconectar", callback_data=f"muspy_disconnect_{user_id}")],
            [InlineKeyboardButton("⬅️ Volver", callback_data=f"muspy_menu_{user_id}")],
        ])

    async def _ask_login(self, query, user_id: int) -> None:
        await query.edit_message_text(
            "🔑 Primero hay que conectar tu cuenta de Muspy.",
            reply_markup=InlineKeyboardMarkup([[self._login_button(user_id, "🔑 Conectar mi cuenta")]]))

    async def muspy_callback_handler(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        """Maneja los callbacks del panel de Muspy"""
        query = update.callback_query
        await query.answer()

        callback_data = query.data
        parts = callback_data.split("_")

        if len(parts) < 3:
            await query.edit_message_text("❌ Error en el callback.")
            return

        action = parts[1]
        user_id = int(parts[-1])

        # Verificar usuario
        if not self._verify_user(update, user_id):
            await query.edit_message_text("❌ Error de autenticación.")
            return

        try:
            if action == "releases":
                if len(parts) > 2 and parts[2] == "page":
                    # Navegación de páginas de releases: muspy_releases_page_X_USERID
                    page = int(parts[3]) if len(parts) > 3 else 0
                    if user_id in self.user_releases_cache:
                        releases = self.user_releases_cache[user_id]
                        await self._show_releases_page(query, user_id, releases, page)
                    else:
                        await query.edit_message_text("❌ Lista de releases expirada. Usa `/muspy` de nuevo.")
                else:
                    # Ver releases por primera vez
                    await self._handle_releases(query, user_id)
            elif action == "artists":
                if len(parts) > 2 and parts[2] == "page":
                    # Navegación de páginas de artistas: muspy_artists_page_X_USERID
                    page = int(parts[3]) if len(parts) > 3 else 0
                    if user_id in self.user_artists_cache:
                        artists = self.user_artists_cache[user_id]
                        await self._show_artists_page(query, user_id, artists, page)
                    else:
                        await query.edit_message_text("❌ Lista de artistas expirada. Usa `/muspy` de nuevo.")
                else:
                    # Listar artistas por primera vez
                    await self._handle_artists(query, user_id)
            elif action == "account":
                await self._show_account(update, user_id)
            elif action == "login":
                # Esto iniciará el ConversationHandler
                await self._start_muspy_login(update, context)
                return
            elif action == "add" and len(parts) > 2 and parts[2] == "artists":
                await self._handle_add_artists(query, user_id)
            elif action == "import" and len(parts) > 2 and parts[2] == "artists":
                await self._handle_import_artists(query, user_id)
            elif action == "disconnect":
                await self._handle_disconnect(query, user_id)
            elif action == "menu":
                await self.muspy_command(update, context)
            else:
                await query.edit_message_text("❌ Acción no reconocida.")

        except Exception as e:
            logger.error(f"Error en callback de Muspy: {e}")
            await query.edit_message_text("❌ Error procesando la solicitud.")

    async def _start_muspy_login(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
        """Inicia el proceso de login de Muspy (inline: edita el panel)"""
        query = update.callback_query
        user_id = int(query.data.split("_")[-1])

        await query.edit_message_text(
            "🔑 *Configuración de Muspy — 1/3*\n\n"
            "📧 Envía tu email de Muspy:",
            parse_mode='Markdown'
        )
        context.user_data['muspy_user_id'] = user_id
        context.user_data['muspy_panel_msg'] = query.message
        return MUSPY_EMAIL

    async def _edit_panel(self, context, text: str, parse_mode='Markdown'):
        """Edita el mensaje del panel guardado en user_data."""
        panel_msg = context.user_data.get('muspy_panel_msg')
        if panel_msg:
            try:
                await panel_msg.edit_text(text, parse_mode=parse_mode)
                return
            except Exception:
                pass

    async def login_email_handler(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
        """Maneja la entrada del email"""
        email = update.message.text.strip()
        try:
            await update.message.delete()
        except Exception:
            pass

        if not email or '@' not in email:
            await self._edit_panel(context,
                "🔑 *Configuración de Muspy — 1/3*\n\n"
                "❌ Email inválido.\n📧 Envía un email válido:"
            )
            return MUSPY_EMAIL

        context.user_data['muspy_email'] = email
        await self._edit_panel(context,
            "🔑 *Configuración de Muspy — 2/3*\n\n"
            f"✅ Email: `{email}`\n\n"
            "🔒 Envía tu contraseña de Muspy:"
        )
        return MUSPY_PASSWORD

    async def login_password_handler(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
        """Maneja la entrada de la contraseña"""
        password = update.message.text.strip()
        try:
            await update.message.delete()
        except Exception:
            pass

        if not password:
            await self._edit_panel(context,
                "🔑 *Configuración de Muspy — 2/3*\n\n"
                "❌ Contraseña vacía.\n🔒 Envía tu contraseña:"
            )
            return MUSPY_PASSWORD

        context.user_data['muspy_password'] = password
        await self._edit_panel(context,
            "🔑 *Configuración de Muspy — 3/3*\n\n"
            "✅ Contraseña guardada.\n\n"
            "🆔 Envía tu User ID de Muspy\n"
            "_(perfil → Settings → User ID)_:"
        )
        return MUSPY_USERID

    async def login_userid_handler(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
        """Maneja la entrada del User ID y completa la configuración"""
        userid = update.message.text.strip()
        try:
            await update.message.delete()
        except Exception:
            pass

        if not userid:
            await self._edit_panel(context,
                "🔑 *Configuración de Muspy — 3/3*\n\n"
                "❌ User ID vacío.\n🆔 Envía tu User ID de Muspy:"
            )
            return MUSPY_USERID

        email = context.user_data.get('muspy_email')
        password = context.user_data.get('muspy_password')
        user_id = context.user_data.get('muspy_user_id')

        if not all([email, password, user_id]):
            await self._edit_panel(context, "❌ Error en los datos. Usa /muspy para reintentar.")
            context.user_data.clear()
            return ConversationHandler.END

        await self._edit_panel(context, "🔍 Verificando credenciales con Muspy...")

        try:
            success, message = self.muspy_service.verify_credentials(email, password, userid)

            if success:
                if self.db.save_muspy_credentials(user_id, email, password, userid):
                    await self._edit_panel(context,
                        "✅ *¡Cuenta de Muspy configurada!*\n\n"
                        f"📧 Email: `{email}`\n"
                        f"🆔 User ID: `{userid}`\n\n"
                        "Usa /muspy para acceder a todas las funciones."
                    )
                    try:
                        import admin_notify
                        tg_username = (
                            update.effective_user.username
                            or str(update.effective_user.id)
                            if update.effective_user else str(user_id)
                        )
                        await admin_notify.notify_async(
                            "muspy_conectado",
                            f"Muspy email: `{email}`",
                            username=tg_username,
                        )
                    except Exception:
                        pass
                else:
                    await self._edit_panel(context, "❌ Error guardando credenciales. Inténtalo de nuevo.")
            else:
                await self._edit_panel(context,
                    f"❌ Error de verificación: {message}\n\nUsa /muspy para reintentar."
                )
        except Exception as e:
            logger.error(f"Error verificando credenciales Muspy: {e}")
            await self._edit_panel(context, "❌ Error de conexión con Muspy. Inténtalo más tarde.")

        context.user_data.clear()
        return ConversationHandler.END

    async def cancel_login(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> int:
        """Cancela el proceso de login"""
        try:
            await update.message.delete()
        except Exception:
            pass
        await self._edit_panel(context, "❌ Configuración de Muspy cancelada.\n\nUsa /muspy para volver al panel.")
        context.user_data.clear()
        return ConversationHandler.END

    async def _handle_releases(self, query, user_id: int):
        """Maneja la consulta de nuevos lanzamientos"""
        credentials = self.db.get_muspy_credentials(user_id)
        if not credentials:
            await self._ask_login(query, user_id)
            return

        await query.edit_message_text("🔍 Obteniendo lanzamientos de Muspy...")

        try:
            email, password, userid = credentials
            releases, status_message = self.muspy_service.get_user_releases(email, password, userid)

            if not releases:
                await query.edit_message_text(
                    f"📭 No se encontraron lanzamientos.\n"
                    f"Estado: {status_message}",
                    reply_markup=self._back(user_id)
                )
                return

            # Filtrar solo lanzamientos futuros
            today = date.today().strftime("%Y-%m-%d")
            future_releases = [r for r in releases if r.get('date', '0000-00-00') >= today]

            if not future_releases:
                await query.edit_message_text(
                    f"📭 No hay próximos lanzamientos anunciados.\n"
                    f"📊 Total de lanzamientos en la base de datos: {len(releases)}",
                    reply_markup=self._back(user_id)
                )
                return

            # Guardar en caché y mostrar primera página
            self.user_releases_cache[user_id] = future_releases
            await self._show_releases_page(query, user_id, future_releases, page=0)

        except Exception as e:
            logger.error(f"Error obteniendo releases: {e}")
            await query.edit_message_text("❌ Error obteniendo lanzamientos de Muspy.")

    async def _handle_artists(self, query, user_id: int):
        """Maneja la consulta de artistas de Muspy"""
        credentials = self.db.get_muspy_credentials(user_id)
        if not credentials:
            await self._ask_login(query, user_id)
            return

        await query.edit_message_text("🔍 Obteniendo artistas de Muspy...")

        try:
            email, password, userid = credentials
            artists, status_message = self.muspy_service.get_user_artists(email, password, userid)

            if not artists:
                await query.edit_message_text(
                    f"📭 No se encontraron artistas.\n"
                    f"Estado: {status_message}",
                    reply_markup=self._back(user_id)
                )
                return

            # Guardar en caché y mostrar primera página
            self.user_artists_cache[user_id] = artists
            await self._show_artists_page(query, user_id, artists, page=0)

        except Exception as e:
            logger.error(f"Error obteniendo artistas: {e}")
            await query.edit_message_text("❌ Error obteniendo artistas de Muspy.")

    async def _handle_add_artists(self, query, user_id: int):
        """Envía a Muspy los artistas del bot que no estén allí, y busca el MBID de los que no lo tengan."""
        credentials = self.db.get_muspy_credentials(user_id)
        if not credentials:
            await self._ask_login(query, user_id)
            return
        if user_id in self._sending:
            await query.message.reply_text("⏳ Ya estoy enviando tus artistas a Muspy. Te aviso al terminar.")
            return
        self._sending.add(user_id)
        try:
            await self._send_artists(query, user_id, credentials)
        except Exception as e:
            logger.error(f"Error añadiendo artistas a Muspy: {type(e).__name__}: {e}")
            await query.message.reply_text("❌ Error al enviar los artistas a Muspy. Vuelve a intentarlo más tarde.")
        finally:
            self._sending.discard(user_id)

    async def _send_artists(self, query, user_id: int, credentials):
        async def show(text, **kwargs):
            try:   # un fallo al pintar el progreso no debe cortar el envío
                await query.edit_message_text(text, **kwargs)
            except TelegramError as e:
                logger.warning(f"No se pudo actualizar el progreso de Muspy: {type(e).__name__}")

        await show("🔍 Mirando qué artistas tienes ya en Muspy...")
        in_muspy, status = await asyncio.to_thread(self.muspy_service.get_user_artists, *credentials)
        if not in_muspy and not status.startswith('Se obtuvieron'):
            await show(f"❌ No he podido leer tu lista de Muspy: {status}", reply_markup=self._back(user_id))
            return
        known = {a.get('mbid') for a in in_muspy}
        followed = self.db.get_user_followed_artists(user_id)
        missing = [a for a in followed if a.get('mbid') and a['mbid'] not in known]
        unidentified = [a for a in followed if not a.get('mbid')]
        summary = f"💿 En Muspy tenías {len(in_muspy)} artistas. De los que sigues en el bot faltaban {len(missing)}."

        async def progress(done, total):
            await show(f"{summary}\n⏳ Enviando: {done} de {total}")

        if missing:
            await show(f"{summary}\n⏳ Enviando...")
        added, errors = await self.muspy_service.sync_artists_to_muspy(*credentials, missing, progress)
        result = f"{summary}\n✅ Añadidos: {added}"
        if not unidentified:
            await show(result + self._left_out(errors), reply_markup=self._back(user_id, 'menu_ver_importar'))
            return
        await show(f"{result}{self._left_out(errors)}\n\n🔎 Hay {len(unidentified)} sin identificar en MusicBrainz, "
                   "y Muspy no los admite así. Los busco ahora y te aviso al terminar.",
                   reply_markup=self._back(user_id, 'menu_ver_importar'))

        await asyncio.to_thread(self._identify, [a['id'] for a in unidentified])
        # Al identificarlo, un artista puede fundirse con otro que ya estaba: se vuelve a leer la lista
        known |= {a['mbid'] for a in missing}
        followed = self.db.get_user_followed_artists(user_id)
        found = [a for a in followed if a.get('mbid') and a['mbid'] not in known]
        added, errors = await self.muspy_service.sync_artists_to_muspy(*credentials, found)
        errors += [f"{a['name']}: sin identificar" for a in followed if not a.get('mbid')]
        await query.message.reply_text(
            f"💿 Búsqueda para Muspy terminada\n✅ Añadidos: {added}" + self._left_out(errors))

    def _identify(self, artist_ids: List[int]):
        """Busca el MBID de cada artista. Bloquea: va en un hilo. Lo que no dé tiempo queda para el lunes."""
        limit = time.monotonic() + IDENTIFY_SECONDS
        for artist_id in artist_ids:
            if time.monotonic() > limit:
                break
            try:
                mb_pendientes.completar(self.db.db_path, artist_id)
            except Exception as e:
                logger.warning(f"No se pudo identificar el artista {artist_id}: {type(e).__name__}")

    @staticmethod
    def _left_out(errors: List[str], limit: int = 40) -> str:
        if not errors:
            return ''
        more = f"\n… y {len(errors) - limit} más" if len(errors) > limit else ''
        return f"\n\n⚠️ Se quedan fuera ({len(errors)}):\n" + "\n".join(f"• {e[:80]}" for e in errors[:limit]) + more

    async def _handle_import_artists(self, query, user_id: int):
        """Maneja la importación de artistas desde Muspy al bot"""
        credentials = self.db.get_muspy_credentials(user_id)
        if not credentials:
            await self._ask_login(query, user_id)
            return

        await query.edit_message_text("🔍 Obteniendo artistas de Muspy...")

        try:
            email, password, userid = credentials
            muspy_artists, status_message = self.muspy_service.get_user_artists(email, password, userid)

            if not muspy_artists:
                await query.edit_message_text(
                    f"📭 No se encontraron artistas en Muspy.\n"
                    f"Estado: {status_message}",
                    reply_markup=self._back(user_id)
                )
                return

            await query.edit_message_text(
                f"⏳ Importando {len(muspy_artists)} artistas desde Muspy...\n"
                f"Esto puede tardar un momento."
            )

            added_count = 0
            error_count = 0

            for i, muspy_artist in enumerate(muspy_artists, 1):
                # Actualizar progreso cada 10 artistas
                if i % 10 == 0 or i == len(muspy_artists):
                    await query.edit_message_text(
                        f"⏳ Progreso: {i}/{len(muspy_artists)}\n"
                        f"✅ Añadidos: {added_count}\n"
                        f"❌ Errores: {error_count}"
                    )

                try:
                    mbid = muspy_artist.get('mbid')
                    if not mbid:
                        error_count += 1
                        continue

                    # Verificar si ya existe en la BD
                    existing_artist_id = self.db.get_artist_by_mbid(mbid)

                    if existing_artist_id:
                        # Ya existe, solo añadir a seguimiento
                        was_new = self.db.add_user_followed_artist_muspy(user_id, existing_artist_id, muspy=True)
                        if was_new:
                            added_count += 1
                    else:
                        # Crear nuevo artista a partir de datos de Muspy
                        candidate = {
                            'mbid': mbid,
                            'name': muspy_artist.get('name', ''),
                            'disambiguation': muspy_artist.get('disambiguation', ''),
                            'type': muspy_artist.get('type', ''),
                            'country': muspy_artist.get('country', ''),
                            'score': 100  # Score alto para artistas de Muspy
                        }

                        artist_id = self.db.create_artist_from_candidate(candidate)
                        if artist_id:
                            self.db.add_user_followed_artist_muspy(user_id, artist_id, muspy=True)
                            added_count += 1
                        else:
                            error_count += 1

                    # Pausa breve
                    await asyncio.sleep(0.1)

                except Exception as e:
                    logger.error(f"Error procesando artista {muspy_artist.get('name')}: {e}")
                    error_count += 1

            # Mensaje final
            message = (
                f"🎉 *Importación completada*\n\n"
                f"✅ Artistas importados: {added_count}\n"
                f"❌ Errores: {error_count}\n"
                f"📊 Total procesados: {len(muspy_artists)}\n\n"
                f"Usa `/list` para ver tus artistas seguidos."
            )
            if added_count > 0:
                try:
                    import admin_notify
                    tg_username = (
                        query.from_user.username
                        or str(query.from_user.id)
                        if query.from_user else str(user_id)
                    )
                    await admin_notify.notify_async(
                        "muspy_importacion",
                        f"{added_count} artistas importados desde Muspy",
                        username=tg_username,
                    )
                except Exception:
                    pass

            await query.edit_message_text(message, parse_mode='Markdown',
                                          reply_markup=self._back(user_id, 'menu_ver_importar'))

        except Exception as e:
            logger.error(f"Error importando artistas: {e}")
            await query.edit_message_text("❌ Error durante la importación.")

    async def _handle_disconnect(self, query, user_id: int):
        """Maneja la desconexión de la cuenta de Muspy"""
        if self.db.clear_muspy_credentials(user_id):
            await query.edit_message_text(
                "✅ Cuenta de Muspy desconectada correctamente.\n"
                "Tus datos han sido eliminados de forma segura.",
                reply_markup=self._back(user_id)
            )
        else:
            await query.edit_message_text(
                "❌ Error al desconectar la cuenta."
            )

    async def _show_releases_page(self, query, user_id: int, releases: List[Dict], page: int = 0):
        """Muestra una página de releases agrupados por fecha con paginación"""
        releases_per_page = 15

        # Agrupar releases por fecha
        releases_by_date = {}
        for release in releases:
            date_str = release.get('date', 'Fecha desconocida')
            if date_str not in releases_by_date:
                releases_by_date[date_str] = []
            releases_by_date[date_str].append(release)

        # Ordenar fechas
        sorted_dates = sorted(releases_by_date.keys(), key=lambda x: x if x != 'Fecha desconocida' else '9999-99-99')

        # Aplanar releases manteniendo agrupación por fecha para paginación
        paginated_items = []
        for date_str in sorted_dates:
            date_releases = releases_by_date[date_str]
            paginated_items.append(('date_header', date_str))
            for release in date_releases:
                paginated_items.append(('release', release))

        # Calcular paginación
        total_pages = (len(paginated_items) + releases_per_page - 1) // releases_per_page

        if page >= total_pages:
            page = total_pages - 1
        elif page < 0:
            page = 0

        start_idx = page * releases_per_page
        end_idx = min(start_idx + releases_per_page, len(paginated_items))
        page_items = paginated_items[start_idx:end_idx]

        # Construir mensaje
        message_lines = [
            f"🎵 *Próximos lanzamientos de Muspy*",
            f"📊 Total: {len(releases)} lanzamientos",
            f"📄 Página {page + 1} de {total_pages}\n"
        ]

        current_date = None
        release_count = 0

        for item_type, item_data in page_items:
            if item_type == 'date_header':
                # Formatear fecha para mostrar
                date_str = item_data
                try:
                    if date_str != 'Fecha desconocida':
                        date_obj = datetime.strptime(date_str, "%Y-%m-%d")
                        formatted_date = date_obj.strftime("%d/%m/%Y")
                    else:
                        formatted_date = date_str
                except:
                    formatted_date = date_str

                if current_date != date_str:
                    current_date = date_str
                    message_lines.append(f"\n📅 *{formatted_date}*")

            elif item_type == 'release':
                release = item_data
                release_count += 1

                artist_name = self.muspy_service.extract_artist_name(release)
                title = self.muspy_service.extract_title(release)
                release_type = self.muspy_service.extract_release_type(release)

                release_line = f"  {release_count}. *{artist_name}* - {title}"
                if release_type != 'Release':
                    release_line += f" _{release_type}_"

                message_lines.append(release_line)

        # Crear botones de navegación
        keyboard = []
        nav_buttons = []

        # Botón anterior
        if page > 0:
            nav_buttons.append(
                InlineKeyboardButton("⬅️ Anterior", callback_data=f"muspy_releases_page_{page-1}_{user_id}")
            )

        # Botón de página actual
        nav_buttons.append(
            InlineKeyboardButton(f"📄 {page + 1}/{total_pages}", callback_data="muspy_current_page")
        )

        # Botón siguiente
        if page < total_pages - 1:
            nav_buttons.append(
                InlineKeyboardButton("Siguiente ➡️", callback_data=f"muspy_releases_page_{page+1}_{user_id}")
            )

        if nav_buttons:
            keyboard.append(nav_buttons)

        # Botón para volver al menú principal
        keyboard.append([
            InlineKeyboardButton("⬅️ Volver", callback_data=f"muspy_menu_{user_id}")
        ])

        message = "\n".join(message_lines)
        reply_markup = InlineKeyboardMarkup(keyboard)

        await query.edit_message_text(message, reply_markup=reply_markup, parse_mode='Markdown')

    async def _send_releases_message(self, query, releases: List[Dict]):
        """Envía mensaje formateado con lanzamientos"""
        # Agrupar por artista para estadísticas
        artists_with_releases = set()
        for release in releases:
            artist_name = self.muspy_service.extract_artist_name(release)
            if artist_name != 'Artista desconocido':
                artists_with_releases.add(artist_name)

        header = f"🎵 *Próximos lanzamientos de Muspy*\n"
        header += f"📊 {len(releases)} lanzamientos de {len(artists_with_releases)} artistas\n\n"

        current_text = header

        for i, release in enumerate(releases[:20], 1):  # Limitar a 20 para no sobrecargar
            artist_name = self.muspy_service.extract_artist_name(release)
            title = self.muspy_service.extract_title(release)
            date_str = release.get('date', 'Fecha desconocida')
            release_type = self.muspy_service.extract_release_type(release)

            # Formatear fecha
            try:
                if date_str != 'Fecha desconocida' and date_str:
                    date_obj = datetime.strptime(date_str, "%Y-%m-%d")
                    formatted_date = date_obj.strftime("%d/%m/%Y")
                else:
                    formatted_date = date_str
            except:
                formatted_date = date_str

            release_text = f"{i}. *{artist_name}* - *{title}*\n"
            release_text += f"   📅 {formatted_date} • 💿 {release_type}\n\n"

            current_text += release_text

        if len(releases) > 20:
            current_text += f"_...y {len(releases) - 20} lanzamientos más_"

        await query.edit_message_text(current_text, parse_mode='Markdown')

    async def _show_artists_page(self, query, user_id: int, artists: List[Dict], page: int = 0):
        """Muestra una página de artistas de Muspy"""
        artists_per_page = 15
        total_pages = (len(artists) + artists_per_page - 1) // artists_per_page

        if page >= total_pages:
            page = total_pages - 1
        elif page < 0:
            page = 0

        start_idx = page * artists_per_page
        end_idx = min(start_idx + artists_per_page, len(artists))
        page_artists = artists[start_idx:end_idx]

        # Construir texto
        message_lines = [
            f"👥 *Artistas de Muspy*",
            f"📊 Total: {len(artists)} artistas",
            f"📄 Página {page + 1} de {total_pages}\n"
        ]

        for i, artist in enumerate(page_artists, start_idx + 1):
            name = artist.get('name', 'Sin nombre')
            disambiguation = artist.get('disambiguation', '')

            artist_line = f"{i}. *{name}*"
            if disambiguation:
                artist_line += f" _{disambiguation}_"

            message_lines.append(artist_line)

        # Crear botones de navegación
        keyboard = []
        nav_buttons = []

        # Botón anterior
        if page > 0:
            nav_buttons.append(
                InlineKeyboardButton("⬅️ Anterior", callback_data=f"muspy_artists_page_{page-1}_{user_id}")
            )

        # Botón de página actual
        nav_buttons.append(
            InlineKeyboardButton(f"📄 {page + 1}/{total_pages}", callback_data="muspy_current_page")
        )

        # Botón siguiente
        if page < total_pages - 1:
            nav_buttons.append(
                InlineKeyboardButton("Siguiente ➡️", callback_data=f"muspy_artists_page_{page+1}_{user_id}")
            )

        if nav_buttons:
            keyboard.append(nav_buttons)

        # Botón para volver al menú principal
        keyboard.append([
            InlineKeyboardButton("⬅️ Volver", callback_data=f"muspy_menu_{user_id}")
        ])

        message = "\n".join(message_lines)
        reply_markup = InlineKeyboardMarkup(keyboard)

        await query.edit_message_text(message, reply_markup=reply_markup, parse_mode='Markdown')

    def _get_or_create_user_id(self, update: Update) -> Optional[int]:
        """Obtiene el user_id del usuario actual"""
        if hasattr(update, 'callback_query') and update.callback_query:
            chat_id = update.callback_query.message.chat_id
        else:
            chat_id = update.effective_chat.id

        user = self.db.get_user_by_chat_id(chat_id)
        return user['id'] if user else None

    def _verify_user(self, update: Update, expected_user_id: int) -> bool:
        """Verifica que el usuario sea el esperado"""
        actual_user_id = self._get_or_create_user_id(update)
        return actual_user_id == expected_user_id
