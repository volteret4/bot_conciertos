---
title: Al bot
weight: 1
---

## Desde ListenBrainz

[ListenBrainz](https://listenbrainz.org/) es una web gratuita que apunta la música que escuchas. El bot puede seguir a los que más escuchas.

1. Envía `/artistas`, pulsa **🔄 Traer o enviar artistas** y luego **📥 Traer de ListenBrainz**. Escribe tu nombre de usuario de ListenBrainz. No vale el de Last.fm.
2. Si quieres más o menos artistas, pulsa **🔢 Cambiar cantidad**.
3. Elige el período, por ejemplo **🌟 De siempre**.
4. Revisa la lista y confirma.

¿No tienes cuenta? Mira [cómo llenarla](../a-listenbrainz).

## Desde Muspy

1. [Conecta Muspy](../../discos), si no lo has hecho.
2. Envía `/artistas`, pulsa **🔄 Traer o enviar artistas** y luego **📥 Traer de Muspy**.

## Desde una lista

1. Escribe un artista por línea en el Bloc de notas (Windows), TextEdit (Mac) o cualquier app de notas que guarde archivos de texto:

   ```
   Los Enemigos
   Sigur Rós
   Björk
   ```

2. Guárdalo como **texto sin formato**. El nombre tiene que acabar en `.txt`.
3. Envía el archivo al chat del bot, como cualquier otro archivo.

El bot los busca y te dice cuáles no ha encontrado. También te avisa si un nombre es dudoso: añade esos con `/addartist`.

## Desde Resident Advisor

1. Descarga tus datos personales desde tu cuenta de [ra.co](https://ra.co/). Es un archivo que empieza por «Personal Data for» y acaba en `.csv`.
2. Envíalo al chat del bot sin cambiarlo.

El bot solo usa la lista de artistas que sigues. El archivo trae también tu correo y tus compras, así que bórralo del chat al terminar.

## Desde Spotify o Last.fm

Pasa primero por ListenBrainz: [desde Spotify](../a-listenbrainz#desde-spotify) o [desde Last.fm](../a-listenbrainz#desde-lastfm). Después, sigue los pasos de [arriba](#desde-listenbrainz).

## Desde tu música, Discogs o RateYourMusic

El bot no puede ver tus archivos, pero esta web saca la lista por ti:

1. Abre **[Importar a Songkick](https://volteret4.github.io/bot_conciertos/songkick/)**. Sirve aunque no uses Songkick.
2. Pulsa **Elegir carpeta** o **Elegir canciones**, o sube el CSV de Discogs o RateYourMusic.
3. Pulsa **Guardar lista (.txt)** y envía ese archivo al chat del bot.

También puedes pasar por [Muspy](../a-muspy). Así recibirás además sus discos nuevos.
