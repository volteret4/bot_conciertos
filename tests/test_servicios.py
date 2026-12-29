"""python -m unittest discover tests   (sin red)"""
import asyncio
import json
import sqlite3
import sys
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import horario
from apis.country_state_city import CountryCityService
from apis import agenda, listenbrainz, mb_artist_info, mb_pendientes, songkick
from apis.muspy_service import MuspyService
from database import ArtistTrackerDatabase
from notifications import WeeklyNotificationService

MBID = 'a74b1b7f-71a5-4011-9441-d0b5e4122711'


def reply(data, status=200):
    r = mock.Mock(status_code=status, text=data if isinstance(data, str) else '', json=lambda: data)
    if status >= 400:
        r.raise_for_status.side_effect = requests.HTTPError(response=r)
    return r


class DbTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = str(Path(tmp.name) / 'a.db')
        self.db = ArtistTrackerDatabase(self.path)
        self.db.init_muspy_tables()
        for p in (mock.patch.object(mb_pendientes, 'encolar'), mock.patch.object(mb_artist_info, 'mb_cache', None)):
            p.start()
            self.addCleanup(p.stop)

    def test_add_user_keeps_existing_data(self):
        self.db.add_user('ana', 10)
        user = self.db.get_user_by_chat_id(10)
        self.db.save_muspy_credentials(user['id'], 'e', 'p', 'u')
        self.db.add_user('ana', 10)      # se repite el registro
        self.db.add_user('ana', -99)     # misma persona escribiendo desde un grupo
        again = self.db.get_user_by_chat_id(10)
        self.assertEqual((again['id'], again['muspy_userid'], again['username']), (user['id'], 'u', 'ana'))
        self.assertEqual(self.db.get_user_by_chat_id(-99)['username'], 'ana_-99')

    def test_muspy_follow_puts_the_mbid_in_the_url(self):
        service = MuspyService()
        with mock.patch.object(service.session, 'put', return_value=reply({})) as put:
            self.assertEqual(service.add_artist_to_muspy('e', 'p', 'u', MBID), 'ok')
            self.assertTrue(put.call_args.args[0].endswith(f'/artists/u/{MBID}'))
            for status, expected in ((400, 'no_existe'), (401, 'credenciales'), (404, 'esperar'), (503, 'esperar')):
                put.return_value = reply({}, status)
                self.assertEqual(service.add_artist_to_muspy('e', 'p', 'u', MBID), expected)
            put.side_effect = requests.Timeout()
            self.assertEqual(service.add_artist_to_muspy('e', 'p', 'u', MBID), 'esperar')

    def test_local_index_avoids_musicbrainz(self):
        with mock.patch.object(mb_artist_info.requests, 'get',
                               return_value=reply({'mbid': MBID, 'name': 'Radiohead', 'ambiguous': False})) as get:
            found, = self.db.search_artist_candidates('radiohead')
        self.assertEqual(found['mbid'], MBID)
        self.assertEqual(get.call_count, 1)
        self.assertIn('/local/artist', get.call_args.args[0])

    def test_single_musicbrainz_search(self):
        artists = {'artists': [{'id': MBID, 'name': 'Radiohead', 'score': 100, 'life-span': {'begin': '1991'}}]}
        with mock.patch.object(mb_artist_info.requests, 'get',
                               side_effect=[reply({}, 404), reply(artists)]) as get:
            found, = self.db.search_artist_candidates('Radiohead')
        self.assertEqual((found['mbid'], found['formed_year'], get.call_count), (MBID, '1991', 2))

    def test_not_found_is_not_the_same_as_down(self):
        with mock.patch.object(mb_artist_info.requests, 'get', side_effect=[reply({}, 404), reply({'artists': []})]):
            self.assertEqual(self.db.search_artist_candidates('zzz'), [])

    def test_musicbrainz_down_adds_by_name_and_completes_later(self):
        with mock.patch.object(mb_artist_info.requests, 'get', side_effect=requests.ConnectionError):
            candidate, = self.db.search_artist_candidates('Radiohead')
        artist = self.db.create_artist_from_candidate(candidate)
        self.assertEqual(self.db.create_artist_from_candidate(dict(candidate, name='radiohead')), artist)
        mb_pendientes.encolar.assert_called_once_with(self.path, artist)
        with mock.patch.object(mb_artist_info, 'mbid_local', return_value={'mbid': MBID, 'ambiguous': False}), \
             mock.patch.object(mb_artist_info, 'get_artist_from_musicbrainz',
                               return_value={'country': 'GB', 'life-span': {'begin': '1991-01'}}):
            mb_pendientes.completar(self.path, artist)
        row = sqlite3.connect(self.path).execute('SELECT mbid, country, formed_year FROM artists').fetchall()
        self.assertEqual(row, [(MBID, 'GB', 1991)])

    def test_late_mbid_merges_with_existing_artist(self):
        self.db.add_user('ana', 10)
        user = self.db.get_user_by_chat_id(10)['id']
        good = self.db.create_artist_from_candidate({'mbid': MBID, 'name': 'Radiohead'})
        dup = self.db.create_artist_from_candidate({'mbid': None, 'name': 'Radio Head'})
        self.db.add_followed_artist(user, dup)
        self.assertEqual(mb_pendientes.asignar_mbid(self.path, dup, MBID), good)
        con = sqlite3.connect(self.path)
        self.assertEqual(con.execute('SELECT user_id, artist_id FROM user_followed_artists').fetchall(), [(user, good)])
        self.assertEqual(con.execute('SELECT COUNT(*) FROM artists').fetchone()[0], 1)


class MuspyTest(unittest.TestCase):
    def pages(self, days):
        rows = [{'mbid': str(i), 'date': str(date.today() + timedelta(days=d))} for i, d in enumerate(days)]
        service = MuspyService()

        def get(url, auth, timeout, params):
            return reply(rows[params['offset']:params['offset'] + params['limit']])
        service.session = mock.Mock(get=mock.Mock(side_effect=get))
        return service

    def test_pages_until_today(self):
        service = self.pages(range(250, -250, -1))
        releases, _ = service.get_user_releases('e', 'p', 'u')
        self.assertEqual(service.session.get.call_count, 3)
        self.assertIn(str(date.today()), [r['date'] for r in releases])
        self.assertEqual(releases, sorted(releases, key=lambda r: r['date']))

    def test_bad_credentials(self):
        service = MuspyService()
        service.session = mock.Mock(get=mock.Mock(return_value=reply({}, 401)))
        self.assertEqual(service.get_user_releases('e', 'p', 'u'), ([], 'Credenciales incorrectas'))


class ConciertosClubTest(unittest.TestCase):
    ROW = {'id': 1, 'url': '/madrid/conciertos/1-x', 'artista': 'Repion + Puño Dragón', 'evento': None,
           'fecha_dia': '2099-01-02', 'hora': '21:00', 'local': {'nombre': 'El Sol', 'ciudad': 'Madrid'}}

    def test_parse(self):
        html = '<script>window.CONCIERTOS_DATA = ' + json.dumps([self.ROW]) + '; otra()</script>'
        with mock.patch.object(agenda.requests, 'get', return_value=reply(html)) as get:
            concert, = agenda.ConciertosClubAgenda().fetch('ES')
            self.assertEqual(agenda.ConciertosClubAgenda().fetch('FR'), [])
        self.assertEqual(get.call_count, 1)
        self.assertIn('Puño Dragón', concert['performers'])
        self.assertEqual((concert['venue'], concert['city'], concert['url']),
                         ('El Sol', 'Madrid', 'https://conciertos.club/madrid/conciertos/1-x'))

    def test_page_changed(self):
        with mock.patch.object(agenda.requests, 'get', return_value=reply('<html></html>')):
            self.assertRaises(RuntimeError, agenda.ConciertosClubAgenda().fetch, 'ES')



class EscenaSevillaTest(unittest.TestCase):
    ROW = """<li itemtype="http://schema.org/MusicEvent"><div class="time"> 21:00 </div>
      <a class="nombre" href="/conciertos/{path}"><strong>Gira Ñ</strong><strong>Arco</strong></a>
      <a class="local">Sala X</a><div itemprop="performer"><meta itemprop="name" content="Arco"></div>
      <meta itemprop="startDate" content="2026-12-02T21:00"></li>"""

    def fetch(self, html):
        r = reply('')
        r.content = html.encode('cp1252')
        with mock.patch.object(agenda.requests, 'get', return_value=r):
            return agenda.EscenaSevillaAgenda().fetch('ES')

    def test_parse_and_session_date(self):
        single, session = self.fetch(self.ROW.format(path='1-arco') + self.ROW.format(path='2-arco/1798470000'))
        self.assertEqual((single['date'], session['date']), ('2026-12-02', '2026-12-28'))
        self.assertEqual((single['name'], single['time'], single['venue']), ('Gira Ñ', '21:00', 'Sala X'))
        self.assertIn('Arco', single['performers'])

    def test_page_changed(self):
        self.assertRaises(RuntimeError, self.fetch, '<html></html>')



class SongkickTest(unittest.TestCase):
    ICS = '\r\n'.join([
        'BEGIN:VCALENDAR', 'X-WR-CALNAME:Songkick: Your Artists (x)',
        'BEGIN:VEVENT', 'DTSTART;VALUE=DATE:20270213',
        'LOCATION:Cartuja Center CITE\\, C/ Leonardo da Vinci\\, 7\\, 41092\\, Seville\\,', '  Spain',
        'SUMMARY:KaseO at Cartuja Center CITE (13 Feb 27)',
        'URL;VALUE=URI:https://www.songkick.com/concerts/1-kaseo-at-cartuja-c', ' enter-cite?utm_content=secreto',
        'END:VEVENT',
        'BEGIN:VEVENT', 'DTSTART;VALUE=DATE:20270212', 'LOCATION:Bar\\, Paris\\, France',
        'SUMMARY:Live at Leeds at Bar (12 Feb 27)', 'END:VEVENT', 'END:VCALENDAR', ''])

    def test_parse(self):
        paris, sevilla = songkick.parse_ics(self.ICS)
        self.assertEqual(paris['artist_name'], 'Live at Leeds')
        self.assertEqual({k: sevilla[k] for k in ('artist_name', 'venue', 'city', 'country_code', 'date', 'url')},
                         {'artist_name': 'KaseO', 'venue': 'Cartuja Center CITE', 'city': 'Seville',
                          'country_code': 'ES', 'date': '2027-02-13',
                          'url': 'https://www.songkick.com/concerts/1-kaseo-at-cartuja-center-cite'})

    def test_merge(self):
        concerts = songkick.parse_ics(self.ICS)
        known = {'Kase.O': [{'date': '2027-02-13'}]}
        self.assertEqual(songkick.merge_into(known, concerts, ['Kase.O'], {'ES'}), 0)
        empty = {}
        self.assertEqual(songkick.merge_into(empty, concerts, ['Kase.O'], {'ES'}), 1)
        self.assertEqual(list(empty), ['Kase.O'])
        self.assertEqual(songkick.merge_into({}, concerts, [], set()), 2)

    def test_shared_bill(self):
        concert = {'artist_name': 'Panda Bear & Sonic Boom, Panda Bear, and Sonic Boom', 'date': '2027-01-29',
                   'country': 'Spain', 'country_code': 'ES'}
        found = {}
        songkick.merge_into(found, [concert], ['Sonic Boom'], {'ES'})
        self.assertEqual(list(found), ['Sonic Boom'])
        self.assertEqual(songkick.merge_into(found, [concert], ['Sonic Boom'], {'ES'}), 0)
        whole = {}
        songkick.merge_into(whole, [dict(concert, artist_name='Simon & Garfunkel')], ['Simon & Garfunkel'], {'ES'})
        self.assertEqual(list(whole), ['Simon & Garfunkel'])

    def test_username(self):
        f = songkick.parse_username
        self.assertEqual(f('https://www.songkick.com/users/ana-1/calendars.ics?filter=x'), 'ana-1')
        self.assertEqual((f('@ana'), f('ana/../x'), f('')), ('ana', None, None))

    def test_errors(self):
        for status in (404, 500):
            with mock.patch.object(songkick.requests, 'get', return_value=reply('', status)):
                self.assertRaises(songkick.SongkickError, songkick.get_concerts, 'x')


class SongkickDbTest(DbTest):
    def test_save_user(self):
        self.db.add_user('ana', 10)
        user = self.db.get_user_by_chat_id(10)['id']
        self.assertTrue(self.db.set_songkick_user(user, 'ana-1'))
        self.assertEqual(self.db.get_user_by_chat_id(10)['songkick_user'], 'ana-1')

    def test_weekly_summary_includes_songkick(self):
        self.db.add_user('ana', 10)
        user = self.db.get_user_by_chat_id(10)
        self.db.set_songkick_user(user['id'], 'x')
        user = dict(self.db.get_user_by_chat_id(10), country_filter='ES')
        service = WeeklyNotificationService(db_path=self.path, telegram_token='t')
        service.send_message = mock.AsyncMock()
        with mock.patch.object(songkick, 'get_concerts', return_value=songkick.parse_ics(SongkickTest.ICS)):
            asyncio.run(service.process_user(user))
        text = service.send_message.call_args.args[1]
        self.assertIn('KaseO', text)
        self.assertIn('Songkick', text)
        self.assertNotIn('Leeds', text)



class ListenBrainzTest(DbTest):
    def test_old_lastfm_name_is_not_reused(self):
        self.db.add_user('ana', 10)
        user = self.db.get_user_by_chat_id(10)['id']
        con = sqlite3.connect(self.path)
        con.execute("INSERT INTO user_lastfm (user_id, lastfm_username, sync_limit) VALUES (?, 'vieja', 150)", (user,))
        con.commit()
        self.assertIsNone(self.db.get_user_lastfm(user))
        self.db.set_user_lastfm(user, 'nueva', {'playcount': 3})
        row = self.db.get_user_lastfm(user)
        self.assertEqual((row['lastfm_username'], row['sync_limit'], row['lastfm_playcount']), ('nueva', 150, 3))

    def test_top_artists_pages(self):
        def get(url, params, headers, timeout):
            rows = [{'artist_name': f'A{i}', 'artist_mbid': MBID, 'listen_count': 1}
                    for i in range(params['offset'], min(130, params['offset'] + params['count']))]
            return reply({'payload': {'artists': rows, 'total_artist_count': 130}})
        service = listenbrainz.ListenBrainzService()
        with mock.patch.object(listenbrainz.requests, 'get', side_effect=get) as call:
            artists, _ = service.get_top_artists('x', '12month', 150)
        self.assertEqual((len(artists), call.call_count, artists[-1]['rank']), (130, 2, 130))
        self.assertEqual(call.call_args.kwargs['params']['range'], 'this_year')

    def test_missing_user_empty_period_and_outage(self):
        service = listenbrainz.ListenBrainzService()
        with mock.patch.object(listenbrainz.requests, 'get', return_value=reply({}, 404)):
            self.assertIsNone(service.get_user_info('x'))
            self.assertIn('no existe', service.get_top_artists('x')[1])
        with mock.patch.object(listenbrainz.requests, 'get', return_value=reply({}, 204)):
            self.assertIn('sin estadísticas', service.get_top_artists('x')[1])
        with mock.patch.object(listenbrainz.requests, 'get', side_effect=requests.ConnectionError):
            self.assertIn('no responde', service.get_top_artists('x')[1])
            self.assertRaises(requests.RequestException, service.get_user_info, 'x')



class HorarioTest(unittest.TestCase):
    def test_zones(self):
        self.assertEqual([str(horario.zona(c)) for c in ('ES', None, 'uk', 'MX', 'AU', '??')],
                         ['Europe/Madrid', 'Europe/Madrid', 'Europe/London', 'America/Mexico_City',
                          'Australia/Sydney', 'Europe/Madrid'])

    def due(self, start, minutes, country='ES', **kw):
        since = datetime.fromisoformat(start).replace(tzinfo=timezone.utc)
        return horario.toca(since, since + timedelta(minutes=minutes), horario.zona(country), '09:00', **kw)

    def test_local_time_winter_and_summer(self):
        self.assertTrue(self.due('2027-01-04T07:59', 1, dia=0))
        self.assertFalse(self.due('2027-01-04T08:59', 1, dia=0))
        self.assertTrue(self.due('2027-07-05T06:59', 1, dia=0))
        self.assertTrue(self.due('2027-01-04T14:59', 1, 'MX', dia=0))
        self.assertFalse(self.due('2027-01-05T07:59', 1, dia=0))   # martes

    def test_late_loop_and_no_repeat(self):
        self.assertTrue(self.due('2027-01-04T07:30', 60, dia=0))
        self.assertFalse(self.due('2027-01-04T08:00', 60, dia=0))

    def test_search_before_crosses_midnight(self):
        # Lunes 09:00 en Sídney; 2 h antes son las 07:00 del lunes allí y el domingo en UTC
        self.assertTrue(self.due('2027-01-03T19:59', 1, 'AU', dia=0, antes=timedelta(hours=2)))

    def test_parse(self):
        self.assertEqual([horario.parse_hora(t) for t in ('9:00', '21:30', '25:00', 'x')], ['09:00', '21:30', None, None])


class CountriesTest(DbTest):
    def setUp(self):
        super().setUp()
        self.uid = self.db.add_user('ana', 10)
        self.sql("UPDATE users SET country_filter='ES' WHERE id=?", self.uid)
        self.service = CountryCityService(None, self.path)

    def sql(self, query, *args):
        con = sqlite3.connect(self.path)
        with con:
            rows = con.execute(query, args).fetchall()
        con.close()
        return rows

    def state(self):
        main = self.sql('SELECT country_filter FROM users WHERE id=?', self.uid)[0][0]
        return main, self.service.get_user_country_codes(self.uid)

    def test_existing_country_is_kept(self):
        self.assertEqual(self.state(), ('ES', {'ES'}))

    def test_add_and_remove_keep_main_country(self):
        self.assertTrue(self.service.add_user_country(self.uid, 'fr'))
        self.assertEqual(self.state(), ('ES', {'ES', 'FR'}))
        self.assertTrue(self.service.remove_user_country(self.uid, 'ES'))
        self.assertEqual(self.state(), ('FR', {'FR'}))
        self.assertFalse(self.service.remove_user_country(self.uid, 'ES'))

    def test_country_replaces_all_and_invalid_changes_nothing(self):
        self.service.add_user_country(self.uid, 'FR')
        self.assertFalse(self.service.set_only_country(self.uid, 'ZZ'))
        self.assertEqual(self.state(), ('ES', {'ES', 'FR'}))
        self.assertTrue(self.service.set_only_country(self.uid, 'UK'))
        self.assertEqual(self.state(), ('GB', {'GB'}))

    def test_search(self):
        names = lambda q: [c['code'] for c in self.service.search_countries(q)]
        self.assertEqual([names(q) for q in ('Francia', 'mexico', 'Spain', 'pt', 'Guinea', 'zzz')],
                         [['FR'], ['MX'], ['ES'], ['PT'], ['GN'], []])
        self.assertGreater(len(names('guin')), 2)

    def test_notifications_see_every_country(self):
        self.service.add_user_country(self.uid, 'FR')
        weekly = WeeklyNotificationService(db_path=self.path, telegram_token='t')
        user = weekly.get_active_users()[0]
        self.assertEqual(weekly.get_user_countries(user), {'ES', 'FR'})
        self.assertEqual(str(weekly.user_timezone(user)), 'Europe/Madrid')


class LoopTest(DbTest):
    def test_run_calls_each_phase_for_due_user(self):
        for chat, country in ((10, 'ES'), (20, 'MX')):
            self.db.add_user(f'u{chat}', chat)
        con = sqlite3.connect(self.path)
        con.execute("UPDATE users SET country_filter='ES', notification_day=0 WHERE chat_id=10")
        con.execute("UPDATE users SET country_filter='MX', notification_day=0 WHERE chat_id=20")
        con.commit()
        service = WeeklyNotificationService(db_path=self.path, telegram_token='t')
        service.process_user = mock.AsyncMock()
        service.search_for_user = mock.AsyncMock()
        times = iter([datetime(2027, 1, 4, 7, 59, tzinfo=timezone.utc), datetime(2027, 1, 4, 8, 0, 5, tzinfo=timezone.utc)])

        class Clock(datetime):
            @classmethod
            def now(cls, tz=None):
                return next(times) if tz else datetime(2027, 1, 4, 8, 0, 5)
        with mock.patch('notifications.datetime', Clock), \
             mock.patch('notifications.asyncio.sleep', side_effect=asyncio.CancelledError):
            self.assertRaises(asyncio.CancelledError, asyncio.run, service.run())
        self.assertEqual([c.args[0]['chat_id'] for c in service.process_user.call_args_list], [10])
        service.search_for_user.assert_not_called()


if __name__ == '__main__':
    unittest.main()
