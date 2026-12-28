// Reúne artistas de varios sitios y crea en el navegador un MP3 mudo por cada uno, con su
// nombre en las etiquetas, en zips de 150. songkick_adb.py crea los mismos MP3: si cambian
// aquí, cambiarlos allí (tests/test_songkick_web.py lo comprueba).
(() => {
  const TANDA = 150;

  const unir = (partes) => {
    const total = new Uint8Array(partes.reduce((n, p) => n + p.length, 0));
    let i = 0;
    for (const p of partes) { total.set(p, i); i += p.length; }
    return total;
  };
  const bytes = (n, valor) => Uint8Array.from({ length: n }, (_, i) => (valor >>> (8 * i)) & 255); // little-endian

  // 5 s de silencio: tramas MPEG-2 Layer III, 8 kb/s, 22050 Hz, mono, con el contenido a cero
  const trama = new Uint8Array(26);
  trama.set([0xff, 0xf3, 0x10, 0xc0]);
  const SILENCIO = unir(Array(192).fill(trama));

  function etiqueta(id, texto) { // ID3v2.3, UTF-16 con BOM
    const datos = new Uint8Array(3 + texto.length * 2);
    datos.set([1, 0xff, 0xfe]);
    for (let i = 0; i < texto.length; i++) datos.set(bytes(2, texto.charCodeAt(i)), 3 + i * 2);
    return unir([new TextEncoder().encode(id), bytes(4, datos.length).reverse(), new Uint8Array(2), datos]);
  }

  function mp3(artista) {
    const marcos = unir([['TPE1', artista], ['TPE2', artista], ['TALB', 'Songkick'], ['TIT2', artista]]
      .map(([id, texto]) => etiqueta(id, texto)));
    const n = marcos.length;
    const tamano = [n >> 21 & 127, n >> 14 & 127, n >> 7 & 127, n & 127];
    return unir([Uint8Array.of(0x49, 0x44, 0x33, 3, 0, 0, ...tamano), marcos, SILENCIO]);
  }

  const CRC = Uint32Array.from({ length: 256 }, (_, n) => {
    for (let k = 0; k < 8; k++) n = n & 1 ? 0xedb88320 ^ (n >>> 1) : n >>> 1;
    return n;
  });
  const crc32 = (datos) => {
    let c = 0xffffffff;
    for (const b of datos) c = CRC[(c ^ b) & 255] ^ (c >>> 8);
    return (c ^ 0xffffffff) >>> 0;
  };

  function zip(archivos) { // sin comprimir; nombres en UTF-8
    const locales = [], indice = [];
    let posicion = 0;
    for (const [nombre, datos] of archivos) {
      const ruta = new TextEncoder().encode(nombre);
      const comun = unir([bytes(2, 20), bytes(2, 0x800), bytes(2, 0), bytes(2, 0), bytes(2, 0x5c21),
        bytes(4, crc32(datos)), bytes(4, datos.length), bytes(4, datos.length), bytes(2, ruta.length), bytes(2, 0)]);
      const local = unir([bytes(4, 0x04034b50), comun, ruta, datos]);
      indice.push(unir([bytes(4, 0x02014b50), bytes(2, 20), comun, new Uint8Array(10), bytes(4, posicion), ruta]));
      locales.push(local);
      posicion += local.length;
    }
    const central = unir(indice);
    return unir([...locales, central, bytes(4, 0x06054b50), bytes(4, 0), bytes(2, archivos.length),
      bytes(2, archivos.length), bytes(4, central.length), bytes(4, posicion), bytes(2, 0)]);
  }

  // ---------- Listas ----------

  const clave = (nombre) => {
    const simple = nombre.normalize('NFKD').replace(/\p{M}/gu, '').toLowerCase();
    return simple.replace(/&/g, ' and ').replace(/[^\p{L}\p{N}]+/gu, '') || simple;
  };

  // Sin repetidos («Sigur Ros» = «Sigur Rós»), en el orden en que llegan
  function unicos(nombres) {
    const vistos = new Map();
    for (const nombre of nombres.map((n) => n.trim()).filter(Boolean)) {
      if (!vistos.has(clave(nombre))) vistos.set(clave(nombre), nombre);
    }
    return [...vistos.values()];
  }
  const leerLista = (texto) => unicos(texto.replace(/^\ufeff/, '').split(/\r?\n/));

  function leerCSV(texto) {
    texto = texto.replace(/^\ufeff/, '');
    const filas = [];
    let fila = [], campo = '', comillas = false;
    const cerrarFila = () => {
      fila.push(campo);
      if (fila.some(Boolean)) filas.push(fila);
      fila = []; campo = '';
    };
    for (let i = 0; i < texto.length; i++) {
      const c = texto[i];
      if (comillas) {
        if (c !== '"') campo += c;
        else if (texto[i + 1] === '"') { campo += '"'; i++; } else comillas = false;
      } else if (c === '"') comillas = true;
      else if (c === ',') { fila.push(campo); campo = ''; }
      else if (c === '\n') cerrarFila();
      else if (c !== '\r') campo += c;
    }
    cerrarFila();
    const cabecera = (filas.shift() || []).map((h) => h.trim());
    return filas.map((f) => Object.fromEntries(cabecera.map((h, i) => [h, (f[i] || '').trim()])));
  }

  // RateYourMusic exporta algunos textos con entidades HTML («&amp;»)
  const sinEntidades = (s) => s.replace(/&(?:#(\d+)|#x([0-9a-f]+)|(amp|quot|apos|lt|gt));/gi, (m, dec, hex, nombre) =>
    nombre ? { amp: '&', quot: '"', apos: "'", lt: '<', gt: '>' }[nombre.toLowerCase()]
      : String.fromCodePoint(dec ? parseInt(dec, 10) : parseInt(hex, 16)));

  // {origen, artistas}, con los que tienen más discos primero; null si no se reconoce el CSV
  function artistasDeCSV(texto) {
    const filas = leerCSV(texto);
    const columnas = Object.keys(filas[0] || {});
    const tiene = (...nombres) => nombres.every((n) => columnas.includes(n));
    let origen, sacar;
    if (tiene('release_id', 'Artist')) {
      origen = 'Discogs'; // «Nirvana (2)» distingue homónimos y «Nombre*» es una variante
      sacar = (f) => [[f.Artist.replace(/\s\(\d+\)/g, '').replace(/\*(?=\s|,|$)/g, '').replace(/^(.+), The$/, 'The $1'), 1]];
    } else if (tiene('RYM Album', 'Last Name')) {
      origen = 'RateYourMusic';
      sacar = (f) => [[[f['First Name'], f['Last Name']].filter(Boolean).join(' '), 1]];
    } else if (tiene('artist', 'mbid')) {
      origen = 'tu carpeta de música'; // «A + B» son varios si hay un MBID para cada uno
      sacar = (f) => {
        const nombres = f.artist.split(' + '), discos = (f.albums || '').split(' | ').length;
        return (nombres.length === f.mbid.split(';').filter(Boolean).length ? nombres : [f.artist]).map((n) => [n, discos]);
      };
    } else {
      const columna = columnas.find((c) => /^(artist|artista|artist[ _]name)$/i.test(c));
      if (!columna) return null;
      origen = 'CSV';
      sacar = (f) => [[f[columna], 1]];
    }
    const total = new Map();
    for (const [bruto, discos] of filas.flatMap(sacar)) {
      const nombre = sinEntidades(bruto).trim(), k = clave(nombre);
      if (!nombre || ['various', 'variousartists', 'unknownartist'].includes(k)) continue;
      const previo = total.get(k) || { nombre, discos: 0 };
      previo.discos += discos;
      total.set(k, previo);
    }
    return { origen, artistas: [...total.values()].sort((a, b) => b.discos - a.discos).map((a) => a.nombre) };
  }

  async function deListenBrainz(usuario, cuantos, avisar) {
    const artistas = [];
    while (artistas.length < cuantos) {
      avisar(artistas.length);
      const url = `https://api.listenbrainz.org/1/stats/user/${encodeURIComponent(usuario)}/artists?range=all_time&count=100&offset=${artistas.length}`;
      const r = await fetch(url);
      if (r.status === 404) throw new Error('ese usuario no existe en ListenBrainz');
      if (r.status === 204) throw new Error('ListenBrainz aún no tiene estadísticas de ese usuario');
      if (!r.ok) throw new Error(`ListenBrainz ha contestado con el error ${r.status}`);
      const { payload } = await r.json();
      artistas.push(...payload.artists.map((a) => a.artist_name));
      if (!payload.artists.length || artistas.length >= payload.total_artist_count) break;
    }
    return artistas.slice(0, cuantos);
  }

  function zipDeTanda(artistas, tanda) {
    const carpeta = `songkick_${String(tanda + 1).padStart(2, '0')}`;
    return zip(artistas.slice(tanda * TANDA, (tanda + 1) * TANDA).map((artista, i) => {
      const nombre = Array.from(artista.replace(/[\\/:*?"<>|\x00-\x1f]/g, '_')).slice(0, 60).join('').replace(/^[ .]+|[ .]+$/g, '');
      return [`${carpeta}/${String(tanda * TANDA + i + 1).padStart(4, '0')} ${nombre}.mp3`, mp3(artista)];
    }));
  }

  if (typeof document === 'undefined') {
    module.exports = { leerLista, artistasDeCSV, mp3, zipDeTanda };
    return;
  }

  // ---------- Página ----------

  const $ = (id) => document.getElementById(id);
  const lista = $('list');
  const cuantos = (n) => `${n} ${n === 1 ? 'artista' : 'artistas'}`;

  function descargar(partes, tipo, nombre) {
    const url = URL.createObjectURL(new Blob(partes, { type: tipo }));
    const enlace = Object.assign(document.createElement('a'), { href: url, download: nombre });
    document.body.append(enlace);
    enlace.click();
    enlace.remove();
    setTimeout(() => URL.revokeObjectURL(url), 60000);
  }

  function apuntar(titulo, texto, mal, linea = document.createElement('li')) {
    linea.replaceChildren(Object.assign(document.createElement('b'), { textContent: titulo }), `: ${texto}`);
    linea.classList.toggle('bad', Boolean(mal));
    $('log').append(linea);
    return linea;
  }

  function pintar() {
    const artistas = leerLista(lista.value);
    $('count').textContent = cuantos(artistas.length);
    $('save').disabled = !artistas.length;
    const botones = [];
    for (let t = 0; t * TANDA < artistas.length; t++) {
      const boton = document.createElement('button');
      boton.textContent = `Descargar tanda ${t + 1} (del ${t * TANDA + 1} al ${Math.min((t + 1) * TANDA, artistas.length)})`;
      boton.onclick = () => {
        descargar([zipDeTanda(artistas, t)], 'application/zip', `songkick_${String(t + 1).padStart(2, '0')}.zip`);
        boton.classList.add('done');
      };
      botones.push(boton);
    }
    $('batches').replaceChildren(...(botones.length ? botones
      : [Object.assign(document.createElement('span'), { className: 'hint', textContent: 'Aún no hay artistas en la lista.' })]));
  }

  function agregar(artistas) { // devuelve cuántos no estaban
    const antes = leerLista(lista.value), ahora = unicos([...antes, ...artistas]);
    lista.value = ahora.join('\n');
    pintar();
    return ahora.length - antes.length;
  }

  async function leerArchivos(archivos) {
    for (const archivo of archivos) {
      const texto = await archivo.text();
      const leido = /\.txt$/i.test(archivo.name) ? { origen: 'lista', artistas: leerLista(texto) } : artistasDeCSV(texto);
      if (!leido?.artistas.length) apuntar(archivo.name, 'no encuentro artistas en este archivo.', true);
      else apuntar(archivo.name, `${leido.origen}, ${cuantos(leido.artistas.length)} (${agregar(leido.artistas)} sin repetir).`);
    }
  }

  $('file').addEventListener('change', async (e) => { await leerArchivos([...e.target.files]); e.target.value = ''; });
  for (const [evento, encima] of [['dragover', true], ['dragleave', false], ['drop', false]]) {
    $('drop').addEventListener(evento, (e) => {
      e.preventDefault();
      $('drop').classList.toggle('over', encima);
      if (evento === 'drop') leerArchivos([...e.dataTransfer.files]);
    });
  }

  async function leerMusica(archivos) {
    const canciones = archivos.filter((a) => /\.(mp3|flac|ogg|oga|opus|m4a|mp4)$/i.test(a.name));
    if (!canciones.length) {
      apuntar('Tu música', 'no hay archivos MP3, FLAC, OGG, Opus o M4A.', true);
      return;
    }
    const linea = apuntar('Tu música', 'leyendo...');
    const botones = [$('pick-folder'), $('pick-songs')];
    for (const b of botones) b.disabled = true;
    const total = new Map();
    let leidas = 0, sinArtista = 0;
    const cola = canciones.values();
    await Promise.all(Array.from({ length: 8 }, async () => { // 8 archivos a la vez
      for (const cancion of cola) {
        const nombres = await window.artistasDe(cancion).catch(() => []);
        if (!nombres.length) sinArtista++;
        for (const nombre of nombres) {
          const previo = total.get(clave(nombre)) || { nombre, canciones: 0 };
          previo.canciones++;
          total.set(clave(nombre), previo);
        }
        if (++leidas % 50 === 0) apuntar('Tu música', `${leidas} de ${canciones.length} canciones...`, false, linea);
      }
    }));
    const artistas = [...total.values()].sort((a, b) => b.canciones - a.canciones).map((a) => a.nombre);
    apuntar('Tu música', `${cuantos(artistas.length)} en ${canciones.length} canciones (${agregar(artistas)} sin repetir).`
      + (sinArtista ? ` ${sinArtista} sin artista en sus datos.` : ''), !artistas.length, linea);
    for (const b of botones) b.disabled = false;
  }
  for (const [boton, campo] of [['pick-folder', 'folder'], ['pick-songs', 'songs']]) {
    $(boton).addEventListener('click', () => $(campo).click());
    $(campo).addEventListener('change', async (e) => { await leerMusica([...e.target.files]); e.target.value = ''; });
  }

  $('lb-go').addEventListener('click', async () => {
    const usuario = $('lb-user').value.trim();
    if (!usuario) { $('lb-user').focus(); return; }
    const linea = apuntar('ListenBrainz', 'preguntando...');
    $('lb-go').disabled = true;
    try {
      const artistas = await deListenBrainz(usuario, Number($('lb-count').value),
        (n) => apuntar('ListenBrainz', `van ${n}. Tarda unos segundos por cada cien...`, false, linea));
      apuntar('ListenBrainz', `${cuantos(artistas.length)} (${agregar(artistas)} sin repetir).`, false, linea);
    } catch (e) {
      apuntar('ListenBrainz', e instanceof TypeError ? 'no responde. Inténtalo más tarde.' : `${e.message}.`, true, linea);
    }
    $('lb-go').disabled = false;
  });

  $('save').addEventListener('click', () => descargar([leerLista(lista.value).join('\n') + '\n'], 'text/plain', 'artistas.txt'));
  $('clear').addEventListener('click', () => { lista.value = ''; $('log').replaceChildren(); pintar(); });
  lista.addEventListener('input', pintar);
  pintar();
})();
