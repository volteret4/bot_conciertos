"""El bot entero contra un Telegram simulado: comandos visibles, botones y preguntas."""

import asyncio
import json
import os
import re
import sqlite3
import sys
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
_dir = tempfile.TemporaryDirectory()
os.environ.update(DB_PATH=f'{_dir.name}/bot.db', TELEGRAM_BOT_CONCIERTOS='1:prueba', TICKETMASTER_API_KEY='x',
                  MB_BASE_URL='http://127.0.0.1:9/ws/2', MB_ESPERA='1')
for name in ('ADMIN_BOT_TOKEN', 'ADMIN_CHAT_ID', 'COUNTRY_CITY_API_KEY'):
    os.environ[name] = ''

import telegram_bot
from handlers.menu_handlers import COMANDOS_VISIBLES, PREGUNTAS, TODOS
from telegram import Update
from telegram.ext import Application
from telegram.request import BaseRequest

UID = 77


class FakeTelegram(BaseRequest):
    def __init__(self):
        self.sent = []

    async def initialize(self): pass
    async def shutdown(self): pass
    @property
    def read_timeout(self): return 1

    async def do_request(self, url, method, request_data=None, **kwargs):
        name, data = url.rsplit('/', 1)[1], (request_data.parameters if request_data else {})
        if name == 'getMe':
            result = {'id': 1, 'is_bot': True, 'first_name': 'b', 'username': 'prueba_bot'}
        elif name in ('sendMessage', 'editMessageText'):
            self.sent.append(data)
            result = {'message_id': len(self.sent) + 100, 'date': 1, 'chat': {'id': UID, 'type': 'private'}, 'text': 'x'}
        else:
            result = True
        return 200, json.dumps({'ok': True, 'result': result}).encode()


class MenuTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.telegram, captured = FakeTelegram(), {}
        build = telegram_bot.Application.builder

        def builder():
            return build().request(self.telegram).get_updates_request(FakeTelegram())
        with mock.patch.object(telegram_bot.Application, 'builder', builder), \
             mock.patch.object(Application, 'run_polling', lambda app, *a, **k: captured.update(app=app)):
            telegram_bot.main()
        self.app = captured['app']
        await self.app.initialize()
        self.errors = []
        self.app.error_handlers.clear()

        async def on_error(update, context):
            self.errors.append(repr(context.error))
        self.app.add_error_handler(on_error)
        self.n = 0

    async def asyncTearDown(self):
        self.assertEqual(self.errors, [])
        await self.app.shutdown()

    async def feed(self, **kind):
        self.n += 1
        before = len(self.telegram.sent)
        await self.app.process_update(Update.de_json({'update_id': self.n, **kind}, self.app.bot))
        return self.telegram.sent[before:]

    @property
    def who(self):
        return {'id': UID, 'is_bot': False, 'first_name': 'Ana', 'username': 'ana'}

    async def write(self, text):
        message = {'message_id': self.n + 1, 'date': 1, 'chat': {'id': UID, 'type': 'private'}, 'from': self.who, 'text': text}
        if text.startswith('/'):
            message['entities'] = [{'type': 'bot_command', 'offset': 0, 'length': len(text.split()[0])}]
        return await self.feed(message=message)

    async def press(self, data):
        return await self.feed(callback_query={
            'id': '1', 'from': self.who, 'chat_instance': '1', 'data': data,
            'message': {'message_id': 5, 'date': 1, 'chat': {'id': UID, 'type': 'private'}, 'text': 'x'}})

    @staticmethod
    def buttons(sent):
        markup = sent[-1].get('reply_markup') or {}
        markup = json.loads(markup) if isinstance(markup, str) else markup
        return [b['callback_data'] for row in markup.get('inline_keyboard', []) for b in row if 'callback_data' in b]

    async def test_every_menu_button_answers(self):
        pending, seen = [f'/{c.command}' for c in COMANDOS_VISIBLES] + ['/start'], set()
        while pending:
            step = pending.pop(0)
            if step in seen or step.startswith(('muspy_', 'gcal_', 'cal_', 'radicale_', 'lastfm_', 'pick_')):
                continue
            seen.add(step)
            sent = await (self.write(step) if step.startswith('/') else self.press(step))
            self.assertTrue(sent, step)
            for text in (s['text'] for s in sent):
                self.assertNotRegex(text, 'Error|no reconocid|Uso incorrecto', step)
            pending += self.buttons(sent)
        self.assertGreater(len(seen), 25)

    async def test_questions_run_the_command(self):
        with mock.patch.object(telegram_bot.db, 'search_artist_candidates',
                               return_value=[{'name': 'Los Enemigos', 'mbid': None, 'score': 100}]) as search:
            self.assertIn('Escribe su nombre', (await self.write('/addartist'))[0]['text'])
            self.assertIn('Ahora sigues', (await self.write('Los Enemigos'))[-1]['text'])
            search.assert_called_once_with('Los Enemigos')
        self.assertIn('Sigues a 1', (await self.write('/artistas'))[0]['text'])
        await self.write('/addcountry')
        self.assertIn('Francia (FR)', (await self.write('Francia'))[-1]['text'])
        await self.write('/addcountry Portugal')
        self.assertEqual([b.split('_')[2] for b in self.buttons(await self.write('/removecountry')) if 'delete' in b],
                         ['FR', 'PT'])

    async def send_file(self, name, content):
        file = mock.Mock(download_as_bytearray=mock.AsyncMock(return_value=bytearray(content.encode())))
        before = len(self.telegram.sent)
        with mock.patch('telegram.Document.get_file', mock.AsyncMock(return_value=file)), \
             mock.patch.object(telegram_bot.asyncio, 'sleep', mock.AsyncMock()), \
             mock.patch.object(telegram_bot.db, 'search_artist_candidates',
                               side_effect=lambda n: [] if n.startswith('Nadie') else [{'name': n, 'mbid': None, 'score': 100}]):
            await self.feed(message={
                'message_id': self.n + 1, 'date': 1, 'chat': {'id': UID, 'type': 'private'}, 'from': self.who,
                'document': {'file_id': 'f', 'file_unique_id': 'u', 'file_name': name}})
            # El importador no bloquea al bot: hay que esperar a su tarea
            await asyncio.gather(*(t for t in asyncio.all_tasks() if t is not asyncio.current_task()
                                   and 'process_update' in t.get_name()))
        return [m['text'] for m in self.telegram.sent[before:]]

    async def test_artists_from_ra(self):
        def forget():
            # La base de datos es común a todas las pruebas
            with sqlite3.connect(os.environ['DB_PATH']) as conn:
                conn.execute('DELETE FROM user_followed_artists')
            conn.close()
        self.addCleanup(forget)
        export = 'Personal Details\r\n"ana","ana@example.com"\r\n\r\nFavourite Djs\r\n"Kode_9"\r\n"Âme"\r\n%s\r\nFavourite Labels\r\n"Ostgut"\r\n'
        texts = await self.send_file('Personal Data for ana.csv', export % '')
        self.assertIn('Añadidos (2)', texts[-1])
        self.assertIn('Kode\\_9', texts[-1])
        self.assertNotRegex(' '.join(texts), 'Ostgut|example')
        # Una lista larga llega entera, repartida en mensajes
        many = ''.join(f'"Nadie con este nombre tan largo {i}"\r\n' for i in range(200))
        texts = await self.send_file('ra.csv', export % many)
        self.assertIn('Ya seguidos (2)', ' '.join(texts))
        self.assertIn('largo 199', texts[-1])
        self.assertLessEqual(max(map(len, texts)), 4096)
        self.assertIn('no es el de ra.co', (await self.send_file('otro.csv', 'Artist,Title\nMoby,Play\n'))[-1])
        self.assertIn('Ya seguidos (1)', (await self.send_file('lista.txt', 'Âme\n'))[-1])

    async def test_known_lists(self):
        await self.write('/start')
        db, handlers = telegram_bot.db, telegram_bot.listas_handlers
        uid = db.get_user_by_chat_id(UID)['id']

        def forget():   # la base de datos es común a todas las pruebas
            for artist in db.get_user_followed_artists(uid):
                db.remove_followed_artist(uid, artist['name'])
        forget()
        self.addCleanup(forget)
        artists = [{'mbid': f'lista-{i}', 'nombre': f'Grupo {i}', **({'fin': 1980} if i in (1, 11) else {})} for i in range(12)]
        fake = type(handlers)(db, handlers.get_user, {'grupos': [{'id': 'es', 'nombre': 'España', 'listas': [
            {'id': 'es-1', 'nombre': 'Años 1', 'fuente': 'X', 'antigua': True, 'guia': True, 'artistas': artists}]}]})
        with mock.patch.object(handlers, 'grupos', fake.grupos), mock.patch.object(handlers, 'listas', fake.listas), \
             mock.patch('apis.mb_pendientes.encolar'):
            self.assertIn('lista_m', self.buttons(await self.write('/artistas')))
            self.assertIn('lista_g_es', self.buttons(await self.press('lista_m')))
            self.assertIn('lista_v_es-1_0', self.buttons(await self.press('lista_g_es')))
            sent = await self.write('/start lista_es-1')
            self.assertIn('reediciones', sent[0]['text'])
            self.assertIn('lista_t_es-1_0_0', self.buttons(sent[:1]))
            await self.press('lista_t_es-1_0_0')
            await self.press('lista_e_es-1_0')
            self.assertEqual(len(db.get_user_followed_artists(uid)), 0)   # nada hasta confirmar
            self.assertIn('a 9 artistas', (await self.press('lista_ok_es-1'))[-1]['text'])
            names = {a['name'] for a in db.get_user_followed_artists(uid)}
            self.assertEqual(names, {f'Grupo {i}' for i in range(12)} - {'Grupo 0', 'Grupo 1', 'Grupo 11'})
            sent = await self.write('/listas ES-1')
            self.assertIn('Ya sigues a 9', sent[0]['text'])
            self.assertIn('lista_ok_es-1', self.buttons(sent))
            self.assertNotIn('lista_ok_es-1', self.buttons(await self.press('lista_n_es-1_0')))
            self.assertIn('lista_g_es', self.buttons(await self.press('lista_v_borrada_0')))
            await self.press('lista_s_es-1_0')
            await self.press('lista_ok_es-1')
            self.assertIn('Ya sigues a todos', (await self.write('/listas es-1'))[0]['text'])

    async def test_show_joins_every_source_once(self):
        day = (date.today() + timedelta(days=30)).isoformat()
        base = {'venue': 'Sala', 'city': 'Sevilla', 'country': 'Spain', 'country_code': 'ES', 'date': day, 'time': '', 'url': ''}

        class Agenda:
            def search_concerts(self, name, code):
                return [{**base, 'artist': name, 'source': 'Conciertos.Club'}] if name in ('Kase.O', 'Triana') else []
        await self.write('/start')
        db = telegram_bot.db
        uid = db.get_user_by_chat_id(UID)['id']
        await self.write('/addcountry España')
        for name in ('Kase.O', 'Triana', 'Los Planetas'):
            with db.get_connection_context() as conn:
                artist = conn.execute('INSERT INTO artists (name) VALUES (?)', (name,)).lastrowid
                conn.execute('INSERT INTO user_followed_artists (user_id, artist_id) VALUES (?, ?)', (uid, artist))
                conn.commit()
        db.save_concert({**base, 'artist_name': 'Los Planetas', 'source': 'Resident Advisor'})
        db.set_songkick_user(uid, 'ana')
        found = [{**base, 'artist_name': n, 'name': n, 'source': 'Songkick'} for n in ('KaseO', 'Medina Azahara')]
        found.append({**base, 'artist_name': 'Fuera', 'country': 'Germany', 'country_code': 'DE', 'source': 'Songkick'})
        with mock.patch.object(telegram_bot, 'get_services', return_value={'agenda_service': Agenda()}), \
             mock.patch('user_services.get_services', return_value={'agenda_service': Agenda()}), \
             mock.patch('apis.songkick.get_concerts', return_value=found):
            sent = [m['text'] for m in await self.write('/show')]
            one = [m['text'] for m in await self.write('/showartist Triana')]
            events = await telegram_bot.calendar_handlers._fetch_concerts(UID, uid, {'ES'})
        self.assertEqual(len(sent), 3)
        for name in ('Kase.O', 'Triana', 'Los Planetas', 'Medina Azahara'):
            self.assertEqual(sent[1].count(f'*{name}*'), 1, name)
        self.assertNotIn('Fuera', sent[1])
        self.assertIn('4 conciertos de 4 artistas', sent[2])
        self.assertIn('Conciertos.Club', one[-1])
        self.assertEqual(len(events), 4)

    async def test_config_lists_the_sources_of_the_countries(self):
        await self.write('/start')
        uid = telegram_bot.db.get_user_by_chat_id(UID)['id']
        telegram_bot.db.set_songkick_user(uid, None)
        await self.write('/country PT')
        text = (await self.write('/config'))[-1]['text']
        self.assertIn('Resident Advisor', text)
        self.assertNotIn('Conciertos.Club', text)
        self.assertIn('Songkick: sin conectar', text)
        await self.write('/addcountry España')
        telegram_bot.db.set_songkick_user(uid, 'ana')
        text = (await self.write('/config'))[-1]['text']
        for source in ('Ticketmaster', 'Resident Advisor', 'Conciertos.Club', 'EscenaenSevilla', 'ciudades que sigues'):
            self.assertIn(source, text)
        telegram_bot.db.set_songkick_user(uid, None)

    async def test_muspy_panel(self):
        await self.write('/start')
        uid = telegram_bot.db.get_user_by_chat_id(UID)['id']
        self.assertEqual(self.buttons(await self.write('/muspy')), [f'muspy_login_{uid}'])
        for step in (f'muspy_import_artists_{uid}', f'muspy_add_artists_{uid}', f'muspy_releases_{uid}'):
            self.assertEqual(self.buttons(await self.press(step)), [f'muspy_login_{uid}'], step)

        telegram_bot.db.save_muspy_credentials(uid, 'ana@example.com', 'x', 'abc')
        self.addCleanup(telegram_bot.db.clear_muspy_credentials, uid)
        panel = [f'muspy_releases_{uid}', f'muspy_artists_{uid}', f'muspy_account_{uid}']
        self.assertEqual(self.buttons(await self.write('/muspy')), panel)
        self.assertEqual(self.buttons(await self.press(f'muspy_menu_{uid}')), panel)
        self.assertEqual(self.buttons(await self.press(panel[2])),
                         [f'muspy_login_{uid}', f'muspy_disconnect_{uid}', f'muspy_menu_{uid}'])
        self.assertEqual(await self.press('muspy_current_page'), [])
        transfer = self.buttons(await self.press('menu_ver_importar'))
        self.assertLessEqual({f'muspy_import_artists_{uid}', f'muspy_add_artists_{uid}'}, set(transfer))
        artists = [{'mbid': '1', 'name': 'Triana'}]
        with mock.patch.object(telegram_bot.muspy_handlers.muspy_service, 'get_user_artists', return_value=(artists, 'ok')):
            self.assertIn('Triana', (await self.press(panel[1]))[-1]['text'])
        self.assertIn('desconectada', (await self.press(f'muspy_disconnect_{uid}'))[-1]['text'])
        self.assertIsNone(telegram_bot.db.get_muspy_credentials(uid))

    async def test_send_to_muspy_only_what_is_missing(self):
        await self.write('/start')
        db, service = telegram_bot.db, telegram_bot.muspy_handlers.muspy_service
        uid = db.get_user_by_chat_id(UID)['id']
        db.save_muspy_credentials(uid, 'ana@example.com', 'x', 'abc')
        self.addCleanup(db.clear_muspy_credentials, uid)

        def forget():   # la base de datos es común a todas las pruebas
            for artist in db.get_user_followed_artists(uid):
                db.remove_followed_artist(uid, artist['name'])
        forget()
        self.addCleanup(forget)
        with mock.patch('apis.mb_pendientes.encolar'):
            for name, mbid in (('Ya está', 'm1'), ('Falta', 'm2'), ('Rechazado', 'm3'), ('Terco', 'm5'),
                               ('Por_buscar', None), ('En Muspy', None), ('Nadie', None)):
                db.add_followed_artist(uid, db.create_artist_from_candidate({'name': name, 'mbid': mbid}))

        def identify(path, artist_id):
            with sqlite3.connect(path) as conn:
                conn.execute("UPDATE artists SET mbid = 'm4' WHERE id = ? AND name = 'Por_buscar'", (artist_id,))
            conn.close()
        tries = []

        def put(e, p, u, mbid):
            tries.append(mbid)
            if mbid == 'm3':
                return 'no_existe'
            return 'esperar' if mbid == 'm5' and tries.count('m5') < 3 else 'ok'   # entra al tercer intento
        handlers, real_sleep = telegram_bot.muspy_handlers, asyncio.sleep
        in_muspy = [{'mbid': 'm1', 'name': 'Ya está'}, {'mbid': 'm6', 'name': 'EN MUSPY'}]
        before = len(self.telegram.sent)
        with mock.patch.object(service, 'get_user_artists', return_value=(in_muspy, 'Se obtuvieron 2 artistas')), \
             mock.patch.object(service, 'add_artist_to_muspy', side_effect=put), \
             mock.patch('handlers.muspy_handlers.asyncio.sleep', lambda s: real_sleep(0)), \
             mock.patch('apis.mb_pendientes.completar', side_effect=identify):
            await self.press(f'muspy_add_artists_{uid}')
            self.assertEqual(db.get_muspy_sending(), [(uid, UID)])
            await handlers._sending[uid]
            texts = [m['text'] for m in self.telegram.sent[before:]]
            self.assertGreaterEqual(tries.count('m5'), 3)
            self.assertEqual(tries.count('m3'), 1)
            self.assertNotIn('m6', tries)    # el MBID salió de la lista de Muspy
            self.assertTrue(any('Lo sigo intentando' in t for t in texts))
            self.assertRegex(texts[-1], r'(?s)terminado.*fuera \(2\)')
            self.assertIn('Rechazado: Muspy dice que no existe', texts[-1])
            self.assertIn('Nadie: sin identificar', texts[-1])
            self.assertEqual((db.get_muspy_sending(), handlers._sending), ([], {}))
            # Si el bot se reinicia a medias, sigue solo
            db.set_muspy_sending(uid, UID)
            handlers.resume_sending(self.app.bot)
            await handlers._sending[uid]
            self.assertEqual(db.get_muspy_sending(), [])
        # Con la contraseña mal no se insiste
        with mock.patch.object(service, 'get_user_artists', return_value=([], 'Credenciales incorrectas')), \
             mock.patch.object(service, 'add_artist_to_muspy') as add:
            await self.press(f'muspy_add_artists_{uid}')
            await handlers._sending[uid]
        self.assertIn('no acepta tu contraseña', self.telegram.sent[-1]['text'])
        add.assert_not_called()

    async def test_command_or_cancel_forgets_the_question(self):
        for step in (lambda: self.write('/help'), lambda: self.press('menu_cancelar')):
            await self.write('/remove')
            await step()
            self.assertEqual(await self.write('Los Enemigos'), [])

    async def test_day_of_the_summary(self):
        await self.write('/start')
        user = telegram_bot.db.get_user_by_chat_id(UID)
        sent = await self.press(f"notif_setday_4_{user['id']}")
        self.assertIn('viernes a las 09:00', sent[0]['text'])

    async def test_full_list_matches_the_registered_commands(self):
        registered = {c for h in self.app.handlers[0] for c in getattr(h, 'commands', ())}
        registered |= {'setup'}
        listed = set(re.findall(r'(?<![<\w])/([a-z_]+)', TODOS))
        self.assertEqual(listed - registered, set())
        self.assertLessEqual({c.command for c in COMANDOS_VISIBLES} | set(PREGUNTAS), registered)
        self.assertEqual(registered - listed - {'start', 'commands', 'adduser', 'lastfm', 'gcal_code', 'playlist'}, set())


if __name__ == '__main__':
    unittest.main()
