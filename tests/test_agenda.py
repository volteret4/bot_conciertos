"""python -m unittest discover tests   (sin red)"""
import json
import sys
import tempfile
import time
import unittest
from datetime import date, timedelta
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from apis import agenda
from apis.ticketmaster import TicketmasterService

DAY = str(date.today() + timedelta(days=30))


def tm_event(id_, name, attractions=(), day=DAY):
    return {'id': id_, 'name': name, 'url': 'https://tm/' + id_,
            'dates': {'start': {'localDate': day}},
            '_embedded': {'venues': [{'name': 'Sala', 'city': {'name': 'Madrid'},
                                      'country': {'name': 'Spain', 'countryCode': 'ES'}}],
                          'attractions': [{'name': a} for a in attractions]}}


class FakeEngine:
    name = 'fake'

    def __init__(self, events):
        self.events, self.calls = events, 0

    def fetch(self, code):
        self.calls += 1
        if isinstance(self.events, Exception):
            raise self.events
        return self.events


class AgendaTest(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.dir = Path(tmp.name)

    def test_normalize(self):
        n = agenda.normalize_name
        self.assertEqual(n('Jean‐Michel Jarre'), n('JEAN-MICHEL JARRE'))
        self.assertEqual(n('Public Image Ltd.'), n('Public Image Ltd'))
        self.assertEqual(n('Âme'), 'ame')
        self.assertEqual(n('Simon & Garfunkel'), n('Simon and Garfunkel'))
        self.assertEqual(n('!!!'), '!!!')
        self.assertNotEqual(n('細野晴臣'), n('横田進'))

    def test_merge(self):
        tm = [{'venue': 'Sala A', 'date': DAY, 'city': 'Madrid'}] * 2
        ra = [{'venue': 'A', 'date': DAY, 'city': ''}, {'venue': 'B', 'date': '2099-01-01', 'city': ''},
              {'venue': 'C', 'date': '2099-01-01', 'city': ''}]
        self.assertEqual([c['venue'] for c in agenda.merge_concerts(tm, ra)], ['Sala A', 'B', 'C'])

    def test_search_and_cache(self):
        engine = FakeEngine([{'date': DAY, 'venue': 'X', 'performers': ['Âme', 'Otro']},
                             {'date': '2020-01-01', 'venue': 'Y', 'performers': ['Ame']}])
        for _ in range(2):  # la segunda instancia lee del disco
            found = agenda.AgendaService([engine], self.dir).search_concerts('ame', 'es')
            self.assertEqual([(c['venue'], c['artist']) for c in found], [('X', 'ame')])
            self.assertNotIn('performers', found[0])
        self.assertEqual(engine.calls, 1)

    def test_failure_uses_stale_and_does_not_hammer(self):
        old = time.time() - 2 * 86400
        (self.dir / 'fake_ES.json').write_text(json.dumps(
            {'timestamp': old, 'events': [{'date': DAY, 'performers': ['Ame']}]}))
        engine = FakeEngine(ValueError('x'))
        service = agenda.AgendaService([engine], self.dir)
        for _ in range(3):
            self.assertEqual(len(service.search_concerts('Ame', 'ES')), 1)
        self.assertEqual(engine.calls, 1)

    def test_ticketmaster_titles_and_date_split(self):
        tm = TicketmasterService('k', self.dir)
        engine = agenda.TicketmasterAgenda(tm, pause=0)
        calls = []

        def get(url, params, timeout):
            calls.append(params)
            total = 1500 if len(calls) == 1 else 1
            event = tm_event(str(len(calls)), 'Fulano + Jim: Gira')
            return mock.Mock(json=lambda: {'page': {'totalElements': total, 'totalPages': 1},
                                           '_embedded': {'events': [event]}})
        with mock.patch.object(agenda.requests, 'get', get):
            events = engine.fetch('ES')
        self.assertEqual(len(calls), 3)
        self.assertLess(calls[1]['endDateTime'], calls[2]['startDateTime'])
        self.assertEqual(len(events), 2)
        self.assertIn('Jim', events[0]['performers'])
        self.assertIn('Fulano', events[0]['performers'])

    def test_resident_advisor(self):
        event = {'id': '7', 'title': 'Noche', 'date': DAY + 'T00:00:00.000',
                 'startTime': DAY + 'T23:30:00.000', 'contentUrl': '/events/7',
                 'artists': [{'name': 'Âme'}], 'venue': None}
        engine = agenda.ResidentAdvisorAgenda(pause=0)
        replies = [{'country': [{'name': 'Spain', 'areas': [{'id': '1', 'name': 'North'},
                                                          {'id': '2', 'name': 'Madrid'}]}]},
                   {'eventListings': {'totalResults': 0, 'data': []}},
                   {'eventListings': {'totalResults': 1, 'data': [{'event': event}]}}]
        with mock.patch.object(engine, '_query', side_effect=replies):
            concert, = engine.fetch('ES')
        self.assertEqual((concert['city'], concert['date'], concert['time'], concert['url'], concert['venue']),
                         ('Madrid', DAY, '23:30:00', 'https://ra.co/events/7', ''))

    def test_artist_search_ignores_punctuation(self):
        tm = TicketmasterService('k', self.dir)
        reply = mock.Mock(json=lambda: {'_embedded': {'events': [
            tm_event('1', 'PiL', ['Public Image Ltd']), tm_event('2', 'x', ['Public'])]}})
        with mock.patch('apis.ticketmaster.requests.get', return_value=reply) as get:
            for _ in range(2):
                found, _msg = tm.search_concerts('Public Image Ltd.', 'ES')
                self.assertEqual([c['id'] for c in found], ['1'])
            self.assertEqual(get.call_count, 1)


if __name__ == '__main__':
    unittest.main()
