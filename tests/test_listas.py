"""Datos de las listas conocidas y lectura de tablas de Wikipedia."""

import json
import re
import sys
import unittest
from pathlib import Path

RAIZ = Path(__file__).resolve().parent.parent
sys.path[:0] = [str(RAIZ), str(RAIZ / 'tools')]
from crear_listas import enlaces


class ListasTest(unittest.TestCase):
    def test_file(self):
        groups = json.loads((RAIZ / 'guia/data/listas.json').read_text(encoding='utf-8'))['grupos']
        lists = [l for g in groups for l in g['listas']]
        self.assertGreater(len(lists), 20)
        ids = [l['id'] for l in lists] + [g['id'] for g in groups]
        self.assertEqual(len(ids), len(set(ids)))
        for l in lists:
            self.assertRegex(l['id'], r'^[a-z0-9-]{2,30}$')   # cabe en un botón y en ?start=
            mbids = [a['mbid'] for a in l['artistas']]
            self.assertEqual(len(mbids), len(set(mbids)), l['id'])
            self.assertTrue(12 <= len(mbids) <= 100, l['id'])
            for a in l['artistas']:
                self.assertTrue(a['nombre'] and re.fullmatch(r'[0-9a-f-]{36}', a['mbid']), a)

    def test_artist_column_with_rowspan(self):
        table = '''{| class="wikitable"
! Year !! Song !! Artist(s) !! Producer
|-
| 1990 || "[[Song A]]" || rowspan="2" | [[Mecano]] || [[Someone]]
|-
| 1991 || "[[Song B]]" || [[Someone]]
|-
| 1992
| "[[Song C]]"
| {{sortname|Tina|Turner}} and [[Cher|la Cher]]
| [[Someone]]
|}'''
        self.assertEqual(enlaces(table, r'^artist'), ['Mecano', 'Mecano', 'Tina Turner', 'Cher'])


if __name__ == '__main__':
    unittest.main()
