# Herramientas para llevar tus artistas de un servicio a otro

[Inicio](../README.md) · [Instalación](INSTALACION.md) · [Uso](USO.md) · **Herramientas**

> Página técnica. Si solo usas el bot, tienes una guía más sencilla en **[volteret4.github.io/bot_conciertos](https://volteret4.github.io/bot_conciertos/artistas/)**.

Busca de dónde a dónde quieres llevar tus artistas. Salvo donde pone «bot», no hace falta tenerlo.

| Desde | Hasta | Con qué | Tipo | ¿Pago? |
|---|---|---|---|---|
| ListenBrainz | Bot | [`/listenbrainz`](#desde-el-bot) | Bot | No |
| Muspy | Bot | [`/artistas` → Traer de Muspy](#desde-el-bot) | Bot | No |
| Bot | Muspy | [`/artistas` → Enviar a Muspy](#desde-el-bot) | Bot | No |
| Un `.txt` | Bot | [Enviar el archivo al chat](#desde-el-bot) | Bot | No |
| Resident Advisor (ra.co) | Bot | [Enviar su `.csv` al chat](#desde-el-bot) | Bot | No |
| Discogs, RateYourMusic | Muspy | [muspy_import](#muspy_import-web-y-programa) | Web | No |
| Carpeta de música | Muspy | [muspy_import](#muspy_import-web-y-programa) | Programa y web | No |
| Last.fm | Muspy | [Importador de Muspy](#importador-de-muspy) | Web | [Ver nota](#importador-de-muspy) |
| Un `.txt` | Muspy | [file_artists_to_muspy.py](#scripts-de-discos_nuevos) | Script | No |
| Spotify | Muspy | [spotify_to_muspy.py](#spotify-premium) | Script | Spotify Premium |
| Airsonic, qBittorrent, ListenBrainz | Muspy | [artist-sync](#artist-sync-comparar-y-elegir) | Web propia | No |
| Last.fm | Muspy | [artist-sync](#artist-sync-comparar-y-elegir) | Web propia | Last.fm Pro |
| Muspy, ListenBrainz | Un `.txt` | [artistas_a_txt.py](#sacar-tus-artistas-a-un-txt) | Script | No |
| ListenBrainz, Discogs, RateYourMusic, carpeta de música, un `.txt` | Songkick | [Importar a Songkick](#songkick-muchos-artistas-de-golpe-android) | Web y móvil Android | No |
| Last.fm, Spotify | ListenBrainz | [Importadores de ListenBrainz](#listenbrainz-traer-tu-historial) | Web | No |

El `.txt`, con un artista por línea, sirve de puente. Por ejemplo, de Muspy a Songkick: sácalos con
`artistas_a_txt.py` y crea con él los audios mudos.

**Tu user ID de Muspy** lo piden el bot y varios scripts. Entra en muspy.com, copia el enlace del icono
RSS y quédate con lo que va detrás de `id=`.

## Desde el bot

- **`/listenbrainz`**: importa los artistas que más escuchas. Puedes elegir el período y la cantidad.
- **`/artistas` → Traer o enviar artistas**: conecta antes tu cuenta de Muspy
  ([cómo](USO.md#discos-nuevos-muspy)) y pulsa **Traer de Muspy** o **Enviar a Muspy**.
  Solo se envían los que falten allí, y al terminar te dice cuáles se han quedado fuera.
- **`.txt`**: envía al chat un archivo con un artista por línea. El bot te dice cuáles no ha encontrado y
  cuáles son ambiguos, para añadirlos con `/addartist`.
- **`.csv` de ra.co**: envía al chat, sin cambiarlo, el archivo «Personal Data for…» que se descarga de tu
  cuenta. El bot solo usa la lista «Favourite Djs». El archivo trae también tu correo, tu IP y tus compras:
  bórralo del chat al terminar.

## muspy_import: web y programa

**[Abrir la web](https://volteret4.github.io/muspy_import/)** ·
[Windows (.exe)](https://github.com/volteret4/muspy_import/releases/latest/download/muspy_import.exe) ·
[Linux (.py)](https://github.com/volteret4/muspy_import/releases/latest/download/muspy_import.py) ·
[Código](https://github.com/volteret4/muspy_import)

La forma más sencilla de llenar Muspy, sin dar tu contraseña:

1. Consigue un CSV de tus artistas:
   - **Discogs**: [exporta tu colección](https://www.discogs.com/users/export).
   - **RateYourMusic**: *Profile → Export your data*.
   - **Tu carpeta de música**: el programa de Windows o Linux lee las etiquetas y crea el CSV.
2. Súbelo a la web y revisa los artistas encontrados.
3. Sigue los pasos de la página: un marcador del navegador los añade a tu cuenta de Muspy.

El programa de Linux necesita `mutagen` y Tkinter:

```bash
pip install mutagen && python3 muspy_import.py
```

## Importador de Muspy

[muspy.com/import](https://muspy.com/import) trae hasta 500 de tus artistas más escuchados en Last.fm.
Solo pide tu usuario.

**Nota:** desde diciembre de 2026, Last.fm cobra por leer datos a quien ofrece el servicio, no a cada
usuario. No hemos comprobado si este importador sigue funcionando.

## Scripts de discos_nuevos

Están en [discos_nuevos](https://github.com/volteret4/discos_nuevos/tree/main/add_artists_muspy). Piden
tu correo, contraseña y user ID de Muspy, en un `.env` o como opciones.

| Script | Qué hace |
|---|---|
| `file_artists_to_muspy.py artistas.txt` | Sigue en Muspy los artistas de un `.txt` |
| `music_path_to_muspy.py /ruta/musica` | Sigue en Muspy los de tu carpeta de música |

Para prepararlos:

```bash
git clone https://github.com/volteret4/discos_nuevos.git && cd discos_nuevos && python3 -m venv venv && venv/bin/pip install requests python-dotenv musicbrainzngs mutagen spotipy
```

Con `--dry-run` ves lo que harían sin cambiar nada:

```bash
venv/bin/python add_artists_muspy/file_artists_to_muspy.py artistas.txt --dry-run
```

El mismo repositorio lleva los discos de Muspy a un calendario (`.ics`, CalDAV o Google).

## Spotify (Premium)

El bot no se conecta a Spotify. `spotify_to_muspy.py`, también de
[discos_nuevos](#scripts-de-discos_nuevos), lee los artistas que sigues allí y los sigue en Muspy.
Spotify exige una cuenta Premium para crear la aplicación que da acceso:

1. Crea una aplicación en [developer.spotify.com](https://developer.spotify.com/dashboard).
2. Pon como *Redirect URI* `http://127.0.0.1:8080/callback`.
3. Lanza el script con sus claves. La primera vez abre el navegador para pedirte permiso:

```bash
venv/bin/python add_artists_muspy/spotify_to_muspy.py --spotify-client-id ID --spotify-client-secret SECRETO --spotify-redirect-uri http://127.0.0.1:8080/callback --muspy-username CORREO --muspy-password CONTRASEÑA --muspy-user-id USERID --dry-run
```

Si la lista es correcta, repítelo sin `--dry-run`.

Para el sentido contrario existe `muspy_to_spotify.py`, pero usa funciones que Spotify retiró en febrero
de 2026 para las aplicaciones personales, así que es probable que falle.

Si no tienes Premium, pasa tu historial de Spotify a
[ListenBrainz](#listenbrainz-traer-tu-historial) e impórtalo desde allí.

## artist-sync: comparar y elegir

[artist-sync](https://github.com/volteret4/artist-sync) es una web que instalas en tu equipo con Docker.
Pone en una tabla los artistas que sigues en Muspy, los de tu biblioteca de Airsonic (o compatible), los de
tus descargas de qBittorrent y los que escuchas, y desde ahí sigues o dejas de seguir en Muspy.

Las escuchas pueden venir de:

- **ListenBrainz**, con la base de datos que crea [scrobbles](https://github.com/volteret4/scrobbles). Gratis.
- **Last.fm**, con `LASTFM_API_KEY`. La clave tiene que ser de una cuenta
  [Pro](https://www.last.fm/api). Pon también `LASTFM_API_URL=https://ws.audioscrobbler.com/2.0/`.

Puedes dejar sin configurar los servicios que no uses.

## ListenBrainz: traer tu historial

[ListenBrainz](https://listenbrainz.org/) es gratuito, y el bot lee de ahí lo que más escuchas. Desde sus
ajustes puedes traer:

- **Last.fm y Libre.fm**: conectando tu cuenta en *Settings → Connect services*.
- **Spotify**: conecta tu cuenta para lo que escuches a partir de ahora. Para lo anterior,
  [pide tu historial a Spotify](https://www.spotify.com/account/privacy/) y sube el `.zip` en
  *Settings → Import listens*.
- **Maloja, Rockbox y otros**: subiendo su archivo en la misma página.

Las estadísticas no se calculan al momento: tus artistas pueden tardar en aparecer en `/listenbrainz`.

## Sacar tus artistas a un `.txt`

`tools/artistas_a_txt.py`, de este repositorio, solo necesita Python:

```bash
python3 tools/artistas_a_txt.py muspy USERID > artistas.txt
```

```bash
python3 tools/artistas_a_txt.py listenbrainz USUARIO > artistas.txt
```

El primero pide el correo y la contraseña de Muspy. El segundo guarda hasta 1.000 artistas, los más
escuchados primero, y puede tardar unos minutos.

## Songkick: muchos artistas de golpe (Android)

La app de Songkick importa los artistas de la música guardada en el móvil. Si ya tienes allí tu
música, basta con importarla desde la app y dar permiso para leer el audio.

Si no, se crea un audio mudo por artista con **[Importar a Songkick](https://volteret4.github.io/bot_conciertos/songkick/)**. Admite los CSV
de Discogs, RateYourMusic y [muspy_import](#muspy_import-web-y-programa), un usuario de ListenBrainz o un
`.txt`. Los audios salen en zips de 150, porque Songkick solo mira unos pocos artistas en cada importación:
hay que importar uno, borrarlo del móvil y seguir con el siguiente.

**Por USB**: con Python, `adb` y la depuración USB activada,
[`songkick_adb.py`](../guia/static/songkick/songkick_adb.py) copia cada tanda, abre Songkick y borra los
audios al terminar. Solo hay que importar en la app y pulsar Intro:

```bash
python3 guia/static/songkick/songkick_adb.py artistas.txt
```

La lista se puede guardar desde la web o [sacar de Muspy o ListenBrainz](#sacar-tus-artistas-a-un-txt).

De cada 150 suelen entrar entre 110 y 140: parece que Songkick descarta a los artistas inactivos.
Solo se guía por el nombre, así que puede elegir a un homónimo. La importación no se repite sola.

Después, conecta tu cuenta al bot con [`/songkick`](USO.md#songkick-opcional).
