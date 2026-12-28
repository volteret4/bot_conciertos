# De dónde salen los conciertos y los discos

| Fuente | Qué cubre | Qué tiene que hacer el usuario |
|---|---|---|
| Ticketmaster | Giras y salas grandes, por país | Nada |
| Resident Advisor | Electrónica y clubes, por país | Nada |
| Conciertos.Club | Toda España menos Sevilla, salas pequeñas incluidas, a unos 3 meses vista | Nada |
| EscenaenSevilla | Sevilla | Nada |
| Muspy | Discos nuevos | Conectar su cuenta |
| Correos de Bandsintown | Los artistas que se sigan en Bandsintown | Solo para quien administra el bot |
| Songkick | Los artistas y ciudades que se sigan en Songkick | Opcional: crear cuenta y usar `/songkick` |

## Para empezar (todos los usuarios)

Las cuatro primeras fuentes funcionan solas. Solo hace falta que el bot sepa a quién sigues y dónde:

1. Abre un chat privado con el bot y envía `/start`.
2. Elige tu país, o envía `/country ES`. Conciertos.Club y EscenaenSevilla solo se usan con España.
3. Añade artistas:
   - de uno en uno: `/addartist Los Enemigos`
   - desde [ListenBrainz](https://listenbrainz.org/), con los que más escuchas: `/listenbrainz`.
     No vale el usuario de Last.fm, que ya no deja leer datos; ListenBrainz permite importar tu
     historial de Last.fm desde sus ajustes, si esa opción sigue disponible
   - desde un `.txt` con un artista por línea: `/cargar_txt`
4. Elige cuándo quieres el resumen semanal: `/notify day 1` (1 = lunes … 7 = domingo) y `/notify 09:00`.
   Si no lo cambias, llega los lunes a las 09:00, hora de tu país. En países con varias zonas horarias
   se usa la de la zona principal (en Estados Unidos, Nueva York).

Para no esperar al resumen, usa `/search`.

Cada concierto indica su fuente si no es Ticketmaster. Los artistas se buscan por nombre, así que
puede colarse un homónimo o un grupo tributo: abre el enlace antes de comprar.

## Discos nuevos: Muspy

1. Crea una cuenta en [muspy.com](https://muspy.com/).
2. Envía `/muspy` al bot y pulsa **Login Muspy**. Pide tres datos: correo, contraseña y user ID.
   Hazlo en el chat privado, nunca en un grupo. La contraseña se guarda sin cifrar en la base de
   datos del bot: usa una que no tengas en ningún otro sitio.
3. En el mismo panel, pulsa **Añadir a Muspy** para enviar allí tus artistas, o **Seguir artistas de
   Muspy** para traerlos al bot.

Los discos salen en el resumen semanal, y el día que se publica uno llega un aviso. Si el resumen
dice «Muspy no está conectado», repite el paso 2.

## Correos de Bandsintown (solo quien administra el bot)

El bot lee **un único buzón**, el configurado en `.env`, y avisa por el **bot de administración**.
Los demás usuarios no pueden conectar su correo.

1. Rellena en `.env`: `IMAP_SERVER`, `IMAP_PORT`, `IMAP_EMAIL`, `IMAP_PASSWORD`, `ADMIN_BOT_TOKEN` y
   `ADMIN_CHAT_ID`. Para guardarlos además en un calendario, las cuatro variables `RADICALE_*`.
2. En Bandsintown, sigue a tus artistas y activa los avisos por correo a esa dirección.
3. Comprueba que funciona, sin enviar ni marcar nada:

```bash
docker exec bot-conciertos python email_concerts.py --dry-run
```

Se revisa cada 2 horas. Solo cuentan los correos sin leer de la bandeja de entrada cuyo remitente sea
Bandsintown: un reenvío manual no sirve, porque cambia el remitente.

Dice y Resident Advisor también mandan avisos por correo, pero **el bot aún no los lee**.
Para añadir uno hace falta un correo real de muestra (ver `SOURCE_PARSERS` en `email_concerts.py`).

## Songkick (opcional)

Añade los conciertos de los artistas que sigas en Songkick, aunque no los sigas en el bot.

1. Crea una cuenta en [songkick.com](https://www.songkick.com/) y sigue a tus artistas.
   Añade también en tu cuenta **todas las ciudades** que te interesen: el calendario solo trae esas.
2. Envía al bot `/songkick` y tu usuario, o la dirección de tu perfil: `/songkick miusuario`.
   No pide contraseña. El bot responde con los conciertos que encuentra en tus países.

Salen en el resumen semanal los que no den ya las otras fuentes. `/show`, `/search` y `/cal` no los
incluyen. `/songkick` a secas los vuelve a consultar, y `/songkick off` lo desconecta.

- La lista de Songkick va aparte: lo que añadas al bot no pasa a Songkick, ni al revés.
- Songkick guarda el calendario hasta 6 horas: los artistas recién añadidos tardan en salir.
- El calendario se lee sin contraseña: quien sepa tu usuario puede ver a qué artistas sigues.

### Añadir muchos artistas de golpe (Android)

La app de Songkick importa los artistas de la música guardada en el móvil. Si ya tienes allí tu
música, basta con importarla desde la app y dar permiso para leer el audio.

Si no, se puede crear un audio mudo por artista. Hacen falta un ordenador con Python y
[ffmpeg](https://ffmpeg.org/), y este repositorio descargado:

1. Escribe `artistas.txt` con un artista por línea, los más importantes primero.
2. Crea los audios. Salen en carpetas de 150 (`01`, `02`…), porque Songkick solo mira unos pocos
   artistas en cada importación:

```bash
python3 tools/audios_songkick.py tandas < artistas.txt
```

3. Copia **solo la carpeta `01`** dentro de `Music` en el móvil. Espera a que un reproductor de música
   muestre esos artistas.
4. Importa desde la app de Songkick.
5. Borra esa carpeta del móvil, copia la siguiente y repite. Si dejas todas a la vez, Songkick no pasa
   de las primeras.

Con el móvil conectado por USB, la depuración activada y `adb` instalado, esta orden hace el cambio de
carpeta (aquí, la tanda 2); con `fin` en vez del número, quita los audios del móvil:

```bash
tools/tanda_songkick.sh tandas 2
```

De cada 150 suelen entrar entre 110 y 140: parece que Songkick descarta a los artistas inactivos.
Solo se guía por el nombre, así que puede elegir a un homónimo. La importación no se repite sola.

## Para quien administra el bot

- `AGENDA_MOTORES` en `.env` elige los motores. Por defecto, todos:
  `ticketmaster,ra,conciertosclub,escenaensevilla`. Los cambios se aplican al recrear el contenedor.
- Conciertos.Club y EscenaenSevilla solo admiten uso personal no comercial.
- `tools/probar_fuentes.sh` comprueba si las webs descartadas responden desde tu conexión.
- Cómo añadir un motor: `CLAUDE.md`, apartado «Motores de conciertos».
