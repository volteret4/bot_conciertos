---
title: Calendario
weight: 5
---

## En cualquier calendario

Envía `/cal` y pulsa **🎵 Conciertos (ICS)** o **💿 Discos (ICS)**. El bot te manda un archivo. Al abrirlo, tu móvil u ordenador te ofrecerá añadirlo al calendario. Vale para Google, Apple y Outlook.

El archivo no se actualiza solo: pide otro cuando quieras los nuevos.

## Google Calendar, conectado

Así el bot puede escribir directamente en tu calendario. Es más fácil desde un ordenador.

{{% steps %}}

### Pide el enlace

Envía `/gcal`, pulsa **🔐 Conectar Google Calendar** y abre el enlace que te da.

### Da permiso

Entra con tu cuenta de Google y acepta.

### Copia el código

Se abrirá una página que parece un error. Es normal. Mira la dirección, arriba en el navegador, y copia lo que hay entre `code=` y el siguiente `&`.

### Envíaselo al bot

```
/gcal_code CÓDIGO
```

{{% /steps %}}

Después, `/gcal` te deja enviar los conciertos o los discos, y activar que se añadan solos.

Si Google no te deja entrar, avisa a quien te pasó el bot.

{{< callout type="info" >}}
¿Usas Radicale u otro calendario CalDAV? Conéctalo con `/radicale`.
{{< /callout >}}
