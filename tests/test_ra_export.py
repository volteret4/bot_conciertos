"""Artistas del CSV de datos personales de ra.co."""

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from apis.ra_export import ra_artists

EXPORT = '\r\n'.join([
    'Personal Details', 'Username,Email,', '"ana","ana@example.com"', '',
    'Favourite Djs', '"Âme"', '"Hercules & Love Affair"', '"Tyler, The Creator"', '"Moby"', '"moby"', '',
    'Favourite Labels', '"Ostgut Ton"', '', 'Order History', 'Order number,Cart IP', '1,127.0.0.1', ''])
ARTISTS = ['Âme', 'Hercules & Love Affair', 'Tyler, The Creator', 'Moby']


class RaExportTest(unittest.TestCase):
    def test_only_the_artists(self):
        self.assertEqual(ra_artists(EXPORT), ARTISTS)
        self.assertEqual(ra_artists('\ufeff' + EXPORT), ARTISTS)

    def test_saved_again_by_a_spreadsheet(self):
        for sep in ',;':
            text = f'Personal Details{sep}{sep}\n{sep}{sep}\nFavourite Djs{sep}{sep}\nÂme{sep}{sep}\nMoby{sep}{sep}\n{sep}{sep}\nFavourite Labels{sep}{sep}\nX{sep}{sep}\n'
            self.assertEqual(ra_artists(text), ['Âme', 'Moby'])

    def test_several_per_line(self):
        self.assertEqual(ra_artists('Favourite Djs\n"Âme", "Moby"\n'), ['Âme', 'Moby'])
        self.assertEqual(ra_artists('Favourite Djs\n"Tyler, The Creator";Moby\n'), ['Tyler, The Creator', 'Moby'])

    def test_empty_or_other_csv(self):
        self.assertEqual(ra_artists('Favourite Djs\n\nFavourite Labels\n"X"\n'), [])
        self.assertIsNone(ra_artists('Artist,Title\nMoby,Play\n'))


if __name__ == '__main__':
    unittest.main()
