// Crea en el navegador un MP3 mudo por artista, con su nombre en las etiquetas, y los
// entrega en zips. Hace lo mismo que tools/audios_songkick.py, sin instalar nada.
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

  const leerLista = (texto) =>
    [...new Set(texto.replace(/^\ufeff/, '').split(/\r?\n/).map((a) => a.trim()).filter(Boolean))];

  function zipDeTanda(artistas, tanda) {
    const carpeta = `songkick_${String(tanda + 1).padStart(2, '0')}`;
    return zip(artistas.slice(tanda * TANDA, (tanda + 1) * TANDA).map((artista, i) => {
      const nombre = Array.from(artista.replace(/[\\/:*?"<>|\x00-\x1f]/g, '_')).slice(0, 60).join('').replace(/^[ .]+|[ .]+$/g, '');
      return [`${carpeta}/${String(tanda * TANDA + i + 1).padStart(4, '0')} ${nombre}.mp3`, mp3(artista)];
    }));
  }

  if (typeof document === 'undefined') { module.exports = { leerLista, zipDeTanda }; return; }

  const caja = document.getElementById('audios-songkick');
  const lista = caja.querySelector('textarea'), archivo = caja.querySelector('input[type=file]');
  const salida = caja.querySelector('.tandas'), estado = caja.querySelector('[role=status]');

  function pintar() {
    const artistas = leerLista(lista.value);
    salida.replaceChildren();
    estado.textContent = artistas.length
      ? `${artistas.length} ${artistas.length === 1 ? 'artista' : 'artistas'}. Descarga solo la primera tanda para empezar.`
      : 'Escribe o pega al menos un artista.';
    for (let t = 0; t * TANDA < artistas.length; t++) {
      const boton = document.createElement('button');
      boton.type = 'button';
      boton.textContent = `Descargar tanda ${t + 1} (del ${t * TANDA + 1} al ${Math.min((t + 1) * TANDA, artistas.length)})`;
      boton.onclick = () => {
        const url = URL.createObjectURL(new Blob([zipDeTanda(artistas, t)], { type: 'application/zip' }));
        const enlace = Object.assign(document.createElement('a'), { href: url, download: `songkick_${String(t + 1).padStart(2, '0')}.zip` });
        document.body.append(enlace);
        enlace.click();
        enlace.remove();
        setTimeout(() => URL.revokeObjectURL(url), 60000);
        boton.classList.add('hecha');
      };
      salida.append(boton);
    }
  }
  lista.addEventListener('input', pintar);
  archivo.addEventListener('change', async () => {
    if (!archivo.files[0]) return;
    lista.value = await archivo.files[0].text();
    pintar();
  });
  if (lista.value) pintar();
})();
