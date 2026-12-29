# Uso

[Inicio](../README.md) · [Instalación](INSTALACION.md) · **Uso** · [Herramientas](EXTRAS.md)

> Página técnica. Si solo usas el bot, tienes una guía más sencilla en **[volteret4.github.io/bot_conciertos](https://volteret4.github.io/bot_conciertos/)**.

- [Primeros pasos](#primeros-pasos)
- [Comandos](#comandos)
- [De dónde salen los conciertos y los discos](#de-dónde-salen-los-conciertos-y-los-discos)
- [Resumen semanal y avisos](#resumen-semanal-y-avisos)
- [Discos nuevos: Muspy](#discos-nuevos-muspy)
- [Songkick](#songkick-opcional)

## Primeros pasos

1. Abre un chat privado con el bot y envía `/start`.
2. Elige tu país, o envía `/country ES`.
3. Añade artistas:
   - de uno en uno: `/addartist Los Enemigos`
   - los que más escuchas en ListenBrainz: `/listenbrainz`
   - desde un `.txt` con un artista por línea: envía el archivo al chat
   - de una lista conocida (éxitos, premios, estilos, críticos): `/listas`
   - los que sigues en ra.co: envía al chat el `.csv` con tus datos que se descarga de allí

   Para traerlos de otros servicios, mira [Extras](EXTRAS.md).
4. Pide los conciertos con `/show`, o espera al resumen de cada semana.

Los artistas se buscan por nombre, así que puede colarse un homónimo o un grupo tributo: abre el enlace
antes de comprar.

## Comandos

Al escribir `/` solo salen `/conciertos`, `/artistas`, `/muspy`, `/cal`, `/config` y `/help`, que agrupan a
los demás con botones. Se definen en `handlers/menu_handlers.py` y el bot los envía a Telegram al arrancar.

| Comando | Qué hace |
|---|---|
| `/setup` | Configuración guiada |
| `/config` | Ver y cambiar tu configuración |
| `/commands` | Lista de comandos |
| **Artistas** | |
| `/addartist <nombre>` | Seguir a un artista |
| `/list` | Ver a quién sigues |
| `/remove` | Dejar de seguir a un artista |
| `/info` | Ficha de tus artistas |
| `/listenbrainz` | Importar los que más escuchas (`/lastfm` hace lo mismo) |
| `/muspy` | Ver los discos nuevos y conectar Muspy |
| **Conciertos y discos** | |
| `/search` | Buscarlos a fondo, uno por uno (tarda bastante) |
| `/show` | Ver los conciertos de tus artistas |
| `/searchartist <nombre>` | Buscar los de un solo artista |
| `/songkick <usuario>` | Añadir los conciertos de tu cuenta de Songkick |
| `/new_albums` | Ver los lanzamientos |
| **País, avisos y calendario** | |
| `/country ES` | Dejar un solo país |
| `/addcountry`, `/removecountry`, `/mycountries` | Seguir varios países |
| `/notify` | Día y hora del resumen |
| `/cal` | Descargar un `.ics` o enviar los eventos a tu calendario |
| `/gcal`, `/radicale` | Conectar Google Calendar o un servidor CalDAV |

## De dónde salen los conciertos y los discos

| Fuente | Qué cubre | Qué tiene que hacer el usuario |
|---|---|---|
| Ticketmaster | Giras y salas grandes, por país | Nada |
| Resident Advisor | Electrónica y clubes, por país | Nada |
| Conciertos.Club | Toda España menos Sevilla, salas pequeñas incluidas, a unos 3 meses vista | Nada |
| EscenaenSevilla | Sevilla | Nada |
| Muspy | Discos nuevos | Conectar su cuenta |
| Correos de Bandsintown | Los artistas que se sigan en Bandsintown | [Solo para quien administra el bot](INSTALACION.md#correos-de-bandsintown) |
| Songkick | Los artistas y ciudades que se sigan en Songkick | Opcional: crear cuenta y usar `/songkick` |

Cada concierto indica su fuente si no es Ticketmaster.

## Resumen semanal y avisos

Viene activado: llega los lunes a las 09:00, hora del país que hayas elegido.

| Para | Envía |
|---|---|
| Cambiar la hora | `/notify 20:30` |
| Cambiar el día (1 = lunes … 7 = domingo) | `/notify day 5` |
| Activarlo o desactivarlo | `/notify toggle` |

Sin país elegido, se usa la hora de España. En países con varias zonas horarias, la de la zona principal
(en Estados Unidos, Nueva York). El aviso de que hoy sale un disco llega a la misma hora, cualquier día.

## Discos nuevos: Muspy

1. Crea una cuenta en [muspy.com](https://muspy.com/).
2. Envía `/muspy` al bot y pulsa **Conectar mi cuenta**. Pide tres datos: correo, contraseña y user ID.
   Hazlo en el chat privado, nunca en un grupo. La contraseña se guarda sin cifrar en la base de
   datos del bot: usa una que no tengas en ningún otro sitio.
3. En `/artistas` → **Traer o enviar artistas**, pulsa **Enviar a Muspy** para enviar allí tus artistas, o
   **Traer de Muspy** para traerlos al bot.

Los discos salen en el resumen semanal, y el día que se publica uno llega un aviso. Si el resumen
dice «Muspy no está conectado», repite el paso 2.

## Songkick (opcional)

Añade los conciertos de los artistas que sigas en Songkick, aunque no los sigas en el bot.

1. Crea una cuenta en [songkick.com](https://www.songkick.com/) y sigue a tus artistas.
   Añade también en tu cuenta **todas las ciudades** que te interesen: el calendario solo trae esas.
2. Envía al bot `/songkick` y tu usuario, o la dirección de tu perfil: `/songkick miusuario`.
   No pide contraseña. El bot responde con los conciertos que encuentra en tus países.

Salen en el resumen semanal, en `/show`, `/search` y `/cal` los que no den ya las otras fuentes.
 `/songkick` a secas los vuelve a consultar, y `/songkick off` lo desconecta.

- La lista de Songkick va aparte: lo que añadas al bot no pasa a Songkick, ni al revés.
- Songkick guarda el calendario hasta 6 horas: los artistas recién añadidos tardan en salir.
- El calendario se lee sin contraseña: quien sepa tu usuario puede ver a qué artistas sigues.

Para llenar tu cuenta de Songkick de una vez, mira
[Extras](EXTRAS.md#songkick-muchos-artistas-de-golpe-android).
