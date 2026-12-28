---
title: Conciertos y Songkick
weight: 4
---

## Dónde busca el bot

Funciona solo, sin que hagas nada, en [los países que elijas](../empezar#varios-países):

| Fuente | Qué encuentra |
|---|---|
| Ticketmaster | Giras y salas grandes de tus países |
| Resident Advisor | Electrónica y clubes de tus países |
| Conciertos.Club | Toda España menos Sevilla, con salas pequeñas |
| EscenaenSevilla | Sevilla |

En `/config` ves las que se usan en tus países.

Para buscarlos, envía `/conciertos` y elige con los botones. También puedes escribirlo:

| Quiero… | Envía |
|---|---|
| Ver los conciertos de mis artistas | `/show` |
| Buscarlos a fondo, uno por uno (tarda bastante) | `/search` |
| Buscar los de un solo artista | `/searchartist Metallica` |

## Añadir Songkick

[Songkick](https://www.songkick.com/) es una web y una app gratuitas de conciertos. Encuentra muchos que no están en las demás, así que merece la pena.

{{% steps %}}

### Crea una cuenta

En [songkick.com](https://www.songkick.com/) o en su app.

### Añade tus ciudades

Pon **todas** las que te interesen. Solo saldrán conciertos de esas ciudades.

### Sigue a tus artistas

Puedes buscarlos uno a uno o [importarlos desde el móvil](../artistas/a-songkick).

### Díselo al bot

Envía `/songkick` y tu nombre de usuario. No te pide la contraseña:

```
/songkick miusuario
```

{{% /steps %}}

Los conciertos nuevos saldrán en tu resumen semanal.

{{< callout type="info" >}}
Los artistas que acabas de añadir en Songkick pueden tardar hasta 6 horas en salir. La lista de Songkick va aparte: lo que sigas en el bot no pasa a Songkick, ni al revés.
{{< /callout >}}

Para quitarlo, envía `/songkick off`. Ten en cuenta que quien sepa tu usuario de Songkick puede ver a qué artistas sigues.
