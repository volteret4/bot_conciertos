#!/usr/bin/env python3
"""
Crea guia/data/listas.json: las «Listas conocidas» del bot y de la guía.

    python3 tools/crear_listas.py --charts charts.db [--cache carpeta] [--proxy http://host:8800]

- Éxitos y premios: tablas de Wikipedia. Cada artista enlaza a su artículo y de ahí se llega a su
  ficha de Wikidata, que da el MBID exacto: no hay homónimos.
- Estilos: discos de charts.db (ensayos_musicales). Son solo nombres: se buscan en el índice local
  de mb_proxy o en Wikidata, y los que no quedan claros se descartan.
- Lo más escuchado: estadísticas públicas de ListenBrainz.

Separaciones y fallecimientos salen de Wikidata. Tarda unos minutos; con --cache, repetirlo es rápido.
"""

import argparse
import hashlib
import json
import re
import sqlite3
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from contextlib import closing
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from apis.agenda import normalize_name

SALIDA = Path(__file__).resolve().parent.parent / 'guia' / 'data' / 'listas.json'
AGENTE = 'bot_conciertos/1.0 (+https://github.com/volteret4/bot_conciertos)'
TAMANO = 50
MINIMO = 12          # una lista con menos artistas no merece la pena
ESTE = date.today().year
# «Artistas» que en realidad no son uno
FUERA = {'89ad4ac3-39f7-470e-963a-56509c546377', '125ec42a-7229-4250-afc5-e057484327fe'}  # VV. AA., [unknown]


class Red:
    def __init__(self, cache):
        self.cache = Path(cache) if cache else None
        if self.cache:
            self.cache.mkdir(parents=True, exist_ok=True)

    def json(self, url, params, post=False):
        query = urllib.parse.urlencode(params)
        path = self.cache / (hashlib.sha1(f'{url}?{query}'.encode()).hexdigest() + '.json') if self.cache else None
        if path and path.exists():
            return json.loads(path.read_text(encoding='utf-8'))
        for intento in range(6):
            request = urllib.request.Request(url if post else f'{url}?{query}', data=query.encode() if post else None,
                                             headers={'User-Agent': AGENTE, 'Accept': 'application/json'})
            try:
                with urllib.request.urlopen(request, timeout=60) as response:
                    data = json.load(response)
                break
            except urllib.error.HTTPError as e:
                if e.code not in (429, 500, 502, 503, 504) or intento == 5:
                    raise
                wait = e.headers.get('Retry-After') or ''
                time.sleep(min(int(wait), 90) if wait.isdigit() else 5 * 2 ** intento)
            except (urllib.error.URLError, TimeoutError):
                if intento == 5:
                    raise
                time.sleep(5 * 2 ** intento)
        time.sleep(0.5)
        if path:
            path.write_text(json.dumps(data), encoding='utf-8')
        return data

    # ─── Wikipedia ───────────────────────────────────────────────────────────

    def _wiki(self, titles, **params):
        """[(título pedido, página)] siguiendo redirecciones."""
        titles = list(dict.fromkeys(titles))
        for i in range(0, len(titles), 50):
            chunk = titles[i:i + 50]
            query = self.json('https://en.wikipedia.org/w/api.php', {
                'action': 'query', 'format': 'json', 'formatversion': 2, 'redirects': 1, 'maxlag': 5,
                'titles': '|'.join(chunk), **params}, post=True).get('query', {})
            final = {t: t for t in chunk}
            for step in ('normalized', 'redirects'):
                moved = {m['from']: m['to'] for m in query.get(step, [])}
                final = {t: moved.get(v, v) for t, v in final.items()}
            pages = {p['title']: p for p in query.get('pages', []) if not p.get('missing')}
            yield from ((t, pages[v]) for t, v in final.items() if v in pages)

    def textos(self, titles):
        return {p['title']: p['revisions'][0]['slots']['main']['content']
                for _, p in self._wiki(titles, prop='revisions', rvprop='content', rvslots='main') if p.get('revisions')}

    def fichas(self, titles):
        """{título enlazado: id de Wikidata}"""
        return {t: p['pageprops']['wikibase_item']
                for t, p in self._wiki(titles, prop='pageprops', ppprop='wikibase_item') if p.get('pageprops')}

    # ─── ListenBrainz ────────────────────────────────────────────────────────

    def oficiales(self, mbids):
        """{mbid: (nombre, año final o None)} según MusicBrainz. Los conciertos se buscan por ese nombre."""
        found, mbids = {}, list(dict.fromkeys(mbids))
        for i in range(0, len(mbids), 25):
            for a in self.json('https://api.listenbrainz.org/1/metadata/artist/', {'artist_mbids': ','.join(mbids[i:i + 25])}):
                if a and a.get('name'):
                    found[a['artist_mbid']] = (a['name'], a.get('end_year'))
        return found

    def definitivos(self, artists):
        """Con el MBID que se llama como el artista y su nombre en MusicBrainz."""
        official = self.oficiales(m for a in artists for m in a.get('mbids', [a['mbid']]))
        for a in artists:
            mbids = [m for m in a.get('mbids', [a['mbid']]) if m in official]
            wanted = {normalize_name(n) for n in (a['nombre'], a.get('titulo')) if n}
            same = [m for m in mbids if normalize_name(official[m][0]) in wanted]
            if not same and len(mbids) != 1:
                print(f"   {a['nombre']}: MBID dudoso, fuera", file=sys.stderr)
                continue
            mbid = (same or mbids)[0]
            name, end = official[mbid]
            yield {'mbid': mbid, 'nombre': name} | ({'fin': f} if (f := a.get('fin') or end) else {})

    # ─── Wikidata ────────────────────────────────────────────────────────────

    def sparql(self, query):
        rows = self.json('https://query.wikidata.org/sparql', {'query': query, 'format': 'json'}, post=True)
        return [{k: v['value'] for k, v in b.items()} for b in rows['results']['bindings']]

    def artistas(self, clave, valores):
        """{valor: artista} de los que tienen MBID. clave: 'item' (id de Wikidata), 'mbid' o 'nombre'."""
        found, valores = {}, list(dict.fromkeys(valores))
        for i in range(0, len(valores), 150):
            chunk = valores[i:i + 150]
            if clave == 'item':
                where = f"VALUES ?a {{ {' '.join('wd:' + v for v in chunk)} }} ?a wdt:P434 ?m."
            elif clave == 'mbid':
                where = f"VALUES ?m {{ {' '.join(json.dumps(v) for v in chunk)} }} ?a wdt:P434 ?m."
            else:
                where = (f"VALUES ?n {{ {' '.join(json.dumps(v, ensure_ascii=False) + '@en' for v in chunk)} }} "
                         "?a rdfs:label ?n; wdt:P434 ?m.")
            rows = self.sparql(
                "SELECT ?a ?m ?n ?en ?mul ?es (YEAR(MIN(?f)) AS ?fin) (YEAR(MIN(?d)) AS ?muerte) WHERE { " + where +
                ' OPTIONAL{?a rdfs:label ?en FILTER(lang(?en)="en")} OPTIONAL{?a rdfs:label ?mul FILTER(lang(?mul)="mul")}'
                ' OPTIONAL{?a rdfs:label ?es FILTER(lang(?es)="es")}'
                ' OPTIONAL{?a wdt:P576 ?f} OPTIONAL{?a wdt:P570 ?d} } GROUP BY ?a ?m ?n ?en ?mul ?es')
            groups = {}
            for r in rows:
                item = r['a'].rsplit('/', 1)[1]
                value = {'item': item, 'mbid': r['m'], 'nombre': r.get('n')}[clave]
                groups.setdefault(value, []).append(r)
            for value, options in groups.items():
                if clave == 'nombre' and len({o['m'] for o in options}) > 1:
                    continue  # homónimos
                r = min(options, key=lambda o: o['m'])
                # Una ficha puede tener varios MBID (la persona y sus alias): se elige en definitivo()
                artist = {'mbid': r['m'], 'mbids': sorted({o['m'] for o in options}),
                          'nombre': r.get('en') or r.get('mul') or r.get('es') or value}
                end = r.get('fin') or r.get('muerte')
                if end:
                    artist['fin'] = int(end)
                found[value] = artist
        return found


# ─── Tablas de Wikipedia ─────────────────────────────────────────────────────

def enlaces(text, columna):
    """
    Artistas enlazados en las tablas de un artículo, solo en las celdas bajo una cabecera que
    coincida con columna. En los premios, tras el artista vienen el disco y sus productores e
    ingenieros (en letra pequeña, entre paréntesis o tras un guion): no cuentan.
    """
    links = []
    for table in re.findall(r'\{\|.*?\n\|\}', text, re.DOTALL):
        table = re.sub(r'<ref[^>]*/>|<ref.*?</ref>|<!--.*?-->|<small>.*?</small>', '', table, flags=re.DOTALL)
        for cell in _rejilla([_celdas(r) for r in re.split(r'\n\|-[^\n]*', table)], columna):
            cell = re.sub(r'\{\{sort(?:name|)\|([^|{}]*)\|([^|{}]*)(?:\|([^|{}=]*))?[^{}]*\}\}',
                          lambda m: m[2] if '[[' in m[2] else f'[[{m[3] or (m[1] + " " + m[2]).strip()}]]', cell, flags=re.I)
            for line in cell.split('\n'):
                found = []
                line = re.sub(r'\[\[([^\]|#]+)[^\]]*\]\]', lambda m: found.append(m[1]) or f'\0{len(found) - 1}\0', line)
                line = re.sub(r"\"[^\"]*\"|''.*?''|\([^()]*\)|\(.*$", '', line)
                line = re.split(r'\s[–—-]\s|[–—]', line)[0]
                links += [_titulo(found[int(n)]) for n in re.findall('\0(\\d+)\0', line) if ':' not in found[int(n)][:9]]
    return [t for t in links if t]


def _titulo(title):
    return title.replace('_', ' ').strip()


def _celdas(row):
    cells = []
    for line in re.split(r'\n(?=[|!])', row):
        line = line.strip()
        if line[:1] not in '|!' or line.startswith(('|+', '{|')) or not line:
            continue
        cells += re.split(r'\|\||!!' if line[0] == '!' else r'\|\|', line[1:])
    return cells


def _rejilla(rows, columna):
    """Las celdas de la columna pedida, teniendo en cuenta rowspan y colspan."""
    targets, pending = None, {}   # pending: posición → [filas que quedan, celda combinada]
    for cells in rows:
        position, line = 0, {}

        def combinadas(position):
            while pending.get(position, (0,))[0] > 0:
                pending[position][0] -= 1
                line[position] = pending[position][1]
                position += 1
            return position
        if not cells:
            continue
        for cell in cells:
            position = combinadas(position)
            attributes = cell.split('|')[0] if '|' in cell and '[[' not in cell.split('|')[0] else ''
            down = re.search(r'rowspan\s*=\s*"?(\d+)', attributes)
            wide = int((re.search(r'colspan\s*=\s*"?(\d+)', attributes) or [0, 1])[1])
            for _ in range(wide):
                line[position] = cell
                if down:
                    pending[position] = [int(down[1]) - 1, cell]
                position += 1
        for extra in sorted(p for p in pending if p >= position):
            combinadas(extra)
        if targets is None:
            targets = [p for p, c in line.items() if re.search(columna, _cabecera(c), re.I)] or None
        else:
            yield from dict.fromkeys(line[p] for p in targets if p in line)


def _cabecera(cell):
    cell = re.sub(r'\{\{#tag.*|\{\{[^{}]*\}\}|\[\[(?:[^\]|]*\|)?|\]\]|\'\'+', '', cell, flags=re.DOTALL)
    return cell.split('|')[-1].strip()


def de_wikipedia(red, titles, columna, recientes=False):
    """Artistas del que más veces sale al que menos; si empatan, según su sitio en la tabla."""
    texts = red.textos(titles)
    if len(texts) < len(set(titles)):
        print(f'   faltan {len(set(titles)) - len(texts)} artículos de {len(titles)}', file=sys.stderr)
    seen, first = Counter(), {}
    for text in texts.values():
        links = enlaces(text, columna)
        for i, link in enumerate(links):
            seen[link] += 1
            first[link] = min(first.get(link, 9e9), -i if recientes else i)
    items = red.fichas(seen)
    people = red.artistas('item', items.values())
    score, order = Counter(), {}
    for link, times in seen.items():
        artist = people.get(items.get(link))
        if artist:
            score[artist['mbid']] += times
            order[artist['mbid']] = min(order.get(artist['mbid'], 9e9), first[link])
    by_mbid = {}
    for link, item in items.items():
        if item in people:
            by_mbid.setdefault(people[item]['mbid'], {**people[item], 'titulo': re.sub(r' \([^)]*\)$', '', link)})
    return [by_mbid[m] for m in sorted(score, key=lambda m: (-score[m], order[m]))]


# ─── charts.db y ListenBrainz ────────────────────────────────────────────────

def de_charts(red, charts, nombres_lista, proxy):
    with closing(sqlite3.connect(f'file:{charts}?mode=ro', uri=True)) as con:
        marks = ','.join('?' * len(nombres_lista))
        rows = con.execute(f"""SELECT e.artist_name, COUNT(DISTINCT e.list_id) n, MIN(COALESCE(e.rank, 999)) r
                               FROM list_entries e JOIN lists l ON l.id = e.list_id WHERE l.name IN ({marks})
                               GROUP BY e.artist_name ORDER BY n DESC, r""", nombres_lista).fetchall()
    names = [r[0] for r in rows]
    local = {n: m for n in names if (m := _local(proxy, n))}
    official = red.oficiales(local.values())
    local = {n: m for n, m in local.items() if m in official and normalize_name(official[m][0]) == normalize_name(n)}
    known = red.artistas('mbid', local.values())
    by_name = red.artistas('nombre', [n for n in names if n not in local])
    result = []
    for name in names:
        mbid = local.get(name)
        artist = known.get(mbid) if mbid else by_name.get(name)
        if mbid:
            artist = {'mbid': mbid, 'nombre': name, **({'fin': artist['fin']} if artist and 'fin' in artist else {})}
        if artist:
            result.append(artist)
    print(f'   {len(result)} de {len(names)} identificados; fuera: '
          + ', '.join(n for n in names if n not in local and n not in by_name)[:300], file=sys.stderr)
    return result


def _local(proxy, name):
    url = f'{proxy}/local/artist?' + urllib.parse.urlencode({'name': name, 'local_only': 1})
    try:
        with urllib.request.urlopen(url, timeout=5) as response:
            data = json.load(response)
    except urllib.error.HTTPError:
        return None
    same = normalize_name(data.get('name') or '') == normalize_name(name)
    return data['mbid'] if data.get('mbid') and same and not data.get('ambiguous') else None


def de_listenbrainz(red, periodo):
    rows = red.json('https://api.listenbrainz.org/1/stats/sitewide/artists',
                    {'range': periodo, 'count': 100})['payload']['artists']
    rows = [r for r in rows if r.get('artist_mbid')]
    ends = red.artistas('mbid', [r['artist_mbid'] for r in rows])
    return [{'mbid': r['artist_mbid'], 'nombre': r['artist_name'],
             **({'fin': e['fin']} if 'fin' in (e := ends.get(r['artist_mbid'], {})) else {})} for r in rows]


# ─── Catálogo ────────────────────────────────────────────────────────────────

ARTISTA = r'^(artist|performer|recording artist|nominee|winner|recipient|performing artist)'


def catalogo(red, charts, proxy):
    def decada(d):
        return range(d, min(d + 10, ESTE + 1))

    yield 'ahora', 'Lo más escuchado', 'lb-ano', f'Lo más escuchado de {ESTE}', 'ListenBrainz', False, \
        lambda: de_listenbrainz(red, 'this_year')
    yield 'ahora', 'Lo más escuchado', 'lb-siempre', 'Lo más escuchado de siempre', 'ListenBrainz', False, \
        lambda: de_listenbrainz(red, 'all_time')
    for d in range(1960, ESTE, 10):
        yield 'es', 'Éxitos en España', f'es-{d}', f'España, años {_anos(d)}', 'Wikipedia: números uno', d < 2010, \
            lambda d=d: de_wikipedia(red, [f'List of number-one singles of {y} (Spain)' if y != 1960 else 'List of Spanish number-one hits of 1960'
                                             for y in decada(d)], ARTISTA)
    for d in range(1960, ESTE, 10):
        yield 'us', 'Éxitos en Estados Unidos', f'us-{d}', f'Estados Unidos, años {_anos(d)}', \
            'Wikipedia: Billboard Hot 100 de cada año', d < 2010, \
            lambda d=d: de_wikipedia(red, [f'Billboard Year-End Hot 100 singles of {y}' for y in decada(d)], ARTISTA)
    for d in range(1960, ESTE, 10):
        yield 'uk', 'Éxitos en el Reino Unido', f'uk-{d}', f'Reino Unido, años {_anos(d)}', 'Wikipedia: números uno', d < 2010, \
            lambda d=d: de_wikipedia(red, [f'List of UK singles chart number ones of the {d}s'], ARTISTA)
    for slug, name, title in (
            ('grammy-disco', 'Grammy al mejor disco', 'Grammy Award for Album of the Year'),
            ('grammy-nuevo', 'Grammy al mejor artista nuevo', 'Grammy Award for Best New Artist'),
            ('latin-disco', 'Grammy Latino al mejor disco', 'Latin Grammy Award for Album of the Year'),
            ('latin-nuevo', 'Grammy Latino al mejor artista nuevo', 'Latin Grammy Award for Best New Artist'),
            ('mercury', 'Mercury Prize', 'Mercury Prize'),
            ('brit-grupo', 'Brit al mejor grupo británico', 'Brit Award for British Group')):
        yield 'premios', 'Premios', slug, name, 'Wikipedia: ganadores y nominados', True, \
            lambda title=title: de_wikipedia(red, [title], ARTISTA, recientes=True)
    for slug, name, lists in (
            ('electronica', 'Electrónica', ['Resident Advisor: The Best Electronic Records of 2000-25']),
            ('idm', 'IDM', ['Pitchfork: The 50 Best IDM Albums of All Time']),
            ('ambient', 'Ambient', ['Pitchfork: The 50 Best Ambient Albums of All Time']),
            ('shoegaze', 'Shoegaze', ['Pitchfork: The 50 Best Shoegaze Albums of All Time']),
            ('britpop', 'Britpop', ['Pitchfork: The 50 Best Britpop Albums']),
            ('metal', 'Rock y metal reciente', [f'Kerrang! The 50 Best Albums of {y}' for y in (2022, 2023, 2024)])):
        yield 'estilos', 'Estilos', slug, name, lists[0].split(':')[0].split(' The ')[0], slug != 'metal', \
            lambda lists=lists: de_charts(red, charts, lists, proxy)


def _anos(d):
    return str(d) if d >= 2000 else str(d % 100)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--charts', required=True)
    parser.add_argument('--proxy', default='http://127.0.0.1:8800')
    parser.add_argument('--cache')
    parser.add_argument('--salida', default=SALIDA)
    args = parser.parse_args()
    red, groups = Red(args.cache), {}
    for group, title, slug, name, source, old, get in catalogo(red, args.charts, args.proxy):
        print(f'{slug}…', file=sys.stderr, flush=True)
        artists, names = [], set()
        for a in red.definitivos(get()[:TAMANO + 20]):
            key = normalize_name(a['nombre'])
            if a['mbid'] not in FUERA and key not in names:
                names.add(key)
                artists.append(a)
        artists = artists[:TAMANO]
        if len(artists) < MINIMO:
            print(f'   solo {len(artists)}: se descarta', file=sys.stderr)
            continue
        groups.setdefault(group, {'id': group, 'nombre': title, 'listas': []})['listas'].append(
            # Los estilos son selecciones de medios: en el bot, pero no en la guía pública
            {'id': slug, 'nombre': name, 'fuente': source, 'antigua': old, 'guia': group != 'estilos', 'artistas': artists})
    out = Path(args.salida)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({'fecha': date.today().isoformat(), 'grupos': list(groups.values())},
                              ensure_ascii=False, indent=1) + '\n', encoding='utf-8')
    print(f"{sum(len(g['listas']) for g in groups.values())} listas en {out}")


if __name__ == '__main__':
    main()
