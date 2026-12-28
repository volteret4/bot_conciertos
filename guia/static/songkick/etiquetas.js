// Lee el artista de un archivo de música (MP3, FLAC, OGG, Opus, M4A) sin cargarlo entero:
// salta de una etiqueta a otra y no toca ni el audio ni las portadas.
(() => {
  const BLOQUE = 16384;
  const latin = new TextDecoder('windows-1252'), utf8 = new TextDecoder();
  const be = (b, i, n) => { let v = 0; for (let k = 0; k < n; k++) v = v * 256 + b[i + k]; return v; };
  const le32 = (b, i) => b[i] + b[i + 1] * 256 + b[i + 2] * 65536 + b[i + 3] * 16777216;
  const syncsafe = (b, i) => b[i] * 2097152 + b[i + 1] * 16384 + b[i + 2] * 128 + b[i + 3];
  const letras = (b, i, n) => String.fromCharCode(...b.subarray(i, i + n));

  // leer(posición, cuántos) → bytes, pidiendo al archivo bloques y no trocitos
  function lector(archivo) {
    let inicio = 0, datos = new Uint8Array(0);
    return async (pos, n) => {
      if (pos < inicio || pos + n > inicio + datos.length) {
        inicio = pos;
        datos = new Uint8Array(await archivo.slice(pos, pos + Math.max(n, BLOQUE)).arrayBuffer());
      }
      return datos.subarray(pos - inicio, pos - inicio + n);
    };
  }

  function textoID3(b) {
    const datos = b.subarray(1);
    if (b[0] === 0) return latin.decode(datos);
    if (b[0] === 3) return utf8.decode(datos);
    if (b[0] === 2) return new TextDecoder('utf-16be').decode(datos);
    // UTF-16 con BOM; con varios valores, cada uno lleva el suyo
    const codigo = datos[0] === 0xfe && datos[1] === 0xff ? 'utf-16be' : 'utf-16le';
    return new TextDecoder(codigo).decode(datos).replace(/\ufeff/g, '');
  }

  const sinSincronia = (b) => b.filter((v, i) => !(v === 0 && i && b[i - 1] === 0xff));

  async function id3(leer, base) {
    const h = await leer(base, 10);
    const version = h[3], fin = 10 + syncsafe(h, 6);
    const v2 = version === 2, largoId = v2 ? 3 : 4, cabecera = v2 ? 6 : 10;
    let pedir = (pos, n) => leer(base + pos, n), limite = fin, pos = 10;
    if (h[5] & 0x80 && version < 4) { // la etiqueta entera está codificada: hay que deshacerlo antes
      const todo = sinSincronia((await leer(base, fin)).slice());
      pedir = async (p, n) => todo.subarray(p, p + n);
      limite = todo.length;
    }
    if (h[5] & 0x40 && !v2) {
      const e = await pedir(pos, 4);
      pos += version === 4 ? syncsafe(e, 0) : 4 + be(e, 0, 4);
    }
    const r = {};
    while (pos + cabecera <= limite) {
      const m = await pedir(pos, cabecera);
      if (m.length < cabecera || !m[0]) break;
      const id = letras(m, 0, largoId);
      const n = v2 ? be(m, 3, 3) : version === 4 ? syncsafe(m, 4) : be(m, 4, 4);
      const campo = { TPE1: 'artista', TP1: 'artista', TPE2: 'delDisco', TP2: 'delDisco' }[id];
      if (campo && n > 1 && n < 65536) {
        let d = await pedir(pos + cabecera, n);
        if (version === 4 && m[9] & 1) d = d.subarray(4);           // lleva delante su tamaño
        if (version === 4 && m[9] & 2) d = sinSincronia(d.slice());
        r[campo] = textoID3(d).split('\0');
      }
      pos += cabecera + n;
    }
    return { ...r, fin: base + fin };
  }

  function comentariosVorbis(b, pos) {
    const r = {};
    pos += 4 + le32(b, pos);
    let n = le32(b, pos);
    for (pos += 4; n > 0 && pos + 4 <= b.length; n--) {
      const largo = le32(b, pos);
      const [, clave, valor] = /^([^=]+)=([^]*)$/.exec(utf8.decode(b.subarray(pos + 4, pos + 4 + Math.min(largo, 4096)))) || [];
      const campo = { ARTIST: 'artista', ALBUMARTIST: 'delDisco', 'ALBUM ARTIST': 'delDisco' }[clave?.toUpperCase()];
      if (campo) (r[campo] ||= []).push(valor);
      pos += 4 + largo;
    }
    return r;
  }

  async function flac(leer, pos) {
    for (pos += 4; ;) {
      const c = await leer(pos, 4);
      if (c.length < 4) return {};
      const n = be(c, 1, 3);
      if ((c[0] & 127) === 4) return comentariosVorbis(await leer(pos + 4, n), 0);
      if (c[0] & 128) return {};
      pos += 4 + n;
    }
  }

  async function ogg(leer) {
    const b = await leer(0, 65536);
    const trozos = [];
    for (let pos = 0; letras(b, pos, 4) === 'OggS' && pos + 27 <= b.length;) { // junta el contenido de las páginas
      const segmentos = b[pos + 26], n = b.subarray(pos + 27, pos + 27 + segmentos).reduce((x, y) => x + y, 0);
      trozos.push(...b.subarray(pos + 27 + segmentos, pos + 27 + segmentos + n));
      pos += 27 + segmentos + n;
    }
    const datos = Uint8Array.from(trozos), texto = latin.decode(datos.subarray(0, 4096));
    const marca = ['\x03vorbis', 'OpusTags'].find((m) => texto.includes(m));
    return marca ? comentariosVorbis(datos, texto.indexOf(marca) + marca.length) : {};
  }

  async function mp4(leer, tamano) {
    const r = {};
    async function recorrer(pos, fin) {
      while (pos + 8 <= fin) {
        const c = await leer(pos, 16);
        if (c.length < 8) return;
        let n = be(c, 0, 4), cabecera = 8;
        if (n === 1 && c.length === 16) { n = be(c, 8, 8); cabecera = 16; } else if (n === 0) n = fin - pos;
        if (n < cabecera) return;
        const tipo = letras(c, 4, 4);
        if (tipo === 'moov' || tipo === 'udta' || tipo === 'ilst') await recorrer(pos + cabecera, pos + n);
        else if (tipo === 'meta') await recorrer(pos + cabecera + 4, pos + n);
        else if ((tipo === '\xa9ART' || tipo === 'aART') && n < 65536) {
          r[tipo === 'aART' ? 'delDisco' : 'artista'] = [utf8.decode((await leer(pos + cabecera + 16, n - cabecera - 16)))];
        }
        if (tipo === 'moov') return;
        pos += n;
      }
    }
    await recorrer(0, tamano);
    return r;
  }

  async function id3v1(archivo) {
    const b = new Uint8Array(await archivo.slice(-128).arrayBuffer());
    return b.length === 128 && letras(b, 0, 3) === 'TAG' ? { artista: [latin.decode(b.subarray(33, 63)).split('\0')[0]] } : {};
  }

  const VARIOS = /^(various( artists)?|varios( artistas)?|va|v\.a\.|unknown artist|artista desconocido|<unknown>)$/i;
  const limpiar = (nombres = []) => nombres.flatMap((n) => n.split(';'))
    .map((n) => n.replace(/\s+[([]?(feat\.?|ft\.?|featuring)\s.*$/i, '').trim()).filter((n) => n && !VARIOS.test(n));

  // Artistas del disco o, si no los hay o es un recopilatorio, los de la canción
  async function artistasDe(archivo) {
    const leer = lector(archivo);
    let r = {}, base = 0;
    let inicio = await leer(0, 12);
    if (letras(inicio, 0, 3) === 'ID3') {
      r = await id3(leer, 0);
      base = r.fin;
      inicio = await leer(base, 12);
    }
    if (!r.artista && !r.delDisco) {
      if (letras(inicio, 0, 4) === 'fLaC') r = await flac(leer, base);
      else if (letras(inicio, 0, 4) === 'OggS') r = await ogg(leer);
      else if (letras(inicio, 4, 4) === 'ftyp') r = await mp4(leer, archivo.size);
      else r = await id3v1(archivo);
    }
    const delDisco = limpiar(r.delDisco);
    return delDisco.length ? delDisco : limpiar(r.artista);
  }

  if (typeof module !== 'undefined') module.exports = { artistasDe };
  else window.artistasDe = artistasDe;
})();
