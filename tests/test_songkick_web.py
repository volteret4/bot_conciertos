"""Página «Importar a Songkick» (con node) y songkick_adb.py contra un adb simulado."""

import json
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

WEB = Path(__file__).resolve().parent.parent / 'guia/static/songkick'
sys.path.insert(0, str(WEB))
sys.dont_write_bytecode = True
import songkick_adb

NAMES = ['Sigur Rós', 'Кино 🎸', 'AC/DC']


@unittest.skipUnless(shutil.which('node'), 'sin node')
class WebTest(unittest.TestCase):
    def run_js(self, code, data):
        script = f'const w=require({json.dumps(str(WEB / "app.js"))});const d=JSON.parse(process.argv[1]);console.log(JSON.stringify({code}))'
        return json.loads(subprocess.run(['node', '-e', script, json.dumps(data)], capture_output=True, text=True, check=True).stdout)

    def test_same_audio_as_the_script(self):
        web = self.run_js("d.map(a=>Buffer.from(w.mp3(a)).toString('hex'))", NAMES)
        self.assertEqual(web, [songkick_adb.mp3(n).hex() for n in NAMES])

    def test_lists_and_csv(self):
        discogs = ('Catalog#,Artist,Title,release_id\r\n1,Nirvana (2),"Uno, dos",1\r\n2,"Cure, The",A,2\r\n'
                   '3,"Cure, The","B ""x""",3\r\n4,Various,C,4\r\n')
        rym = 'RYM Album, First Name,Last Name,Title\n1,Nick,Cave &amp; The Bad Seeds,A\n2,,Triana,B\n'
        app = '\ufeffartist,mbid,albums,source_name\nA + B,x;y,uno,A y B\nFlorence + The Machine,z,uno | dos,F\n'
        result = self.run_js('d.map(w.artistasDeCSV)', [discogs, rym, app, 'a,b\n1,2\n', ''])
        self.assertEqual(result, [
            {'origen': 'Discogs', 'artistas': ['The Cure', 'Nirvana']},
            {'origen': 'RateYourMusic', 'artistas': ['Nick Cave & The Bad Seeds', 'Triana']},
            {'origen': 'tu carpeta de música', 'artistas': ['Florence + The Machine', 'A', 'B']},
            None, None])
        self.assertEqual(self.run_js('w.leerLista(d)', '\ufeffTriana\r\n\r\ntriana\nSigur Ros\nSigur Rós\n!!!\n'),
                         ['Triana', 'Sigur Ros', '!!!'])


    @unittest.skipUnless(shutil.which('ffmpeg'), 'sin ffmpeg')
    def test_artist_tags(self):
        folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        cover = folder / 'cover.png'
        subprocess.run(['ffmpeg', '-v', 'error', '-f', 'lavfi', '-i', 'nullsrc=s=400x400,geq=random(1)*255:128:128',
                        '-frames:v', '1', cover], check=True)
        cases = [('a.mp3', ['-id3v2_version', '3']), ('b.mp3', ['-id3v2_version', '4']), ('c.flac', []),
                 ('d.ogg', ['-c:a', 'libvorbis']), ('e.opus', ['-c:a', 'libopus']), ('f.m4a', [])]
        tags = ['-metadata', 'artist=Sigur Rós feat. Otro', '-metadata', 'title=x']
        audio = ['ffmpeg', '-v', 'error', '-f', 'lavfi', '-i', 'anullsrc=r=48000:cl=stereo']
        for name, options in cases:
            picture = ['-i', cover, '-map', '0:a', '-map', '1:v', '-disposition:v', 'attached_pic', '-c:v', 'copy'] \
                if name[0] in 'abcf' else []
            subprocess.run([*audio, *picture, '-t', '1', *options, *tags, folder / name], check=True)
        subprocess.run([*audio, '-t', '1', *tags, '-metadata', 'album_artist=AC/DC', folder / 'h.mp3'], check=True)
        subprocess.run([*audio, '-t', '1', *tags, '-metadata', 'album_artist=Various Artists', folder / 'i.flac'], check=True)
        (folder / 'g.mp3').write_bytes(b'\xff\xfb' + bytes(500) + b'TAG' + bytes(30)
                                       + 'Sigur Rós'.encode('latin-1').ljust(30, b'\0') + bytes(65))
        (folder / 'j.mp3').write_bytes(songkick_adb.mp3('Кино 🎸'))
        (folder / 'k.mp3').write_bytes(b'\xff\xfb' + bytes(500))
        (folder / 'l.m4a').write_bytes(b'')
        script = (f'const t=require({json.dumps(str(WEB / "etiquetas.js"))}),fs=require("fs");(async()=>{{const r={{}};'
                  'for(const f of process.argv.slice(1))r[require("path").basename(f)]=await t.artistasDe(await fs.openAsBlob(f));'
                  'console.log(JSON.stringify(r))})()')
        files = sorted(str(f) for f in folder.iterdir() if f != cover)
        done = subprocess.run(['node', '-e', script, *files], capture_output=True, text=True)
        self.assertEqual(done.returncode, 0, done.stderr)
        found = [value for _, value in sorted(json.loads(done.stdout).items())]
        self.assertEqual(found, [['Sigur Rós']] * 7 + [['AC/DC'], ['Sigur Rós'], ['Кино 🎸'], [], []])


FAKE_ADB = r'''#!/bin/sh
R="$FAKE_PHONE"; echo "$*" >> "$R/log"
case "$1" in
  devices) printf 'List of devices attached\nabc\tdevice\n\n';;
  get-state) echo device;;
  push) cp -r "$2" "$R/tanda"; ls "$R/tanda" | wc -l >> "$R/pushed";;
  shell) case "$2" in
    rm*) rm -rf "$R/tanda";;
    "pm list"*) echo package:com.songkick;;
    *"projection artist"*) printf 'Row: 0 artist=Triana\nRow: 1 artist=A, B=C\nRow: 2 artist=A, B=C\nRow: 3 artist=<unknown>\nRow: 4 artist=NULL\n';;
    "content query"*) for f in "$R"/tanda/*; do echo "Row: 0 _id=1"; done;;
  esac;;
esac
'''


@unittest.skipIf(os.name == 'nt', 'adb simulado en sh')
class AdbTest(unittest.TestCase):
    def run_script(self, answers, *args):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        fake = root / 'adb'
        fake.write_text(FAKE_ADB)
        fake.chmod(fake.stat().st_mode | stat.S_IEXEC)
        (root / 'artistas.txt').write_text('\n'.join(f'Grupo {i}' for i in range(5)), encoding='utf-8')
        env = {**os.environ, 'PATH': f'{root}:{os.environ["PATH"]}', 'FAKE_PHONE': str(root)}
        done = subprocess.run([sys.executable, WEB / 'songkick_adb.py', root / 'artistas.txt', '--tanda', '2', *args],
                              input=answers, capture_output=True, text=True, env=env, timeout=30)
        self.assertEqual(done.returncode, 0, done.stderr)
        self.assertFalse((root / 'tanda').exists())
        return done.stdout, [int(n) for n in (root / 'pushed').read_text().split()]

    def test_every_batch(self):
        out, pushed = self.run_script('\n\n\n')
        self.assertEqual(pushed, [2, 2, 1])
        self.assertIn('Hecho', out)

    def test_read_music_from_phone(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        (root / 'adb').write_text(FAKE_ADB)
        (root / 'adb').chmod(0o755)
        env = {**os.environ, 'PATH': f'{root}:{os.environ["PATH"]}', 'FAKE_PHONE': str(root)}
        order = [sys.executable, WEB / 'songkick_adb.py', '--leer', root / 'lista.txt']
        subprocess.run(order, env=env, check=True, capture_output=True, timeout=30)
        self.assertEqual((root / 'lista.txt').read_text(encoding='utf-8'), 'A, B=C\nTriana\n')
        self.assertNotEqual(subprocess.run(order, env=env, capture_output=True, timeout=30).returncode, 0)

    def test_stop_and_resume(self):
        out, pushed = self.run_script('\nq\n')
        self.assertEqual(pushed, [2, 2])
        self.assertIn('--desde 2 --tanda 2', out)
        self.assertEqual(self.run_script('\n', '--desde', '3')[1], [1])


if __name__ == '__main__':
    unittest.main()
