---
title: Avisos
weight: 2
---

El bot te escribe en dos casos:

- **Resumen semanal**, con los próximos conciertos y discos de tus artistas. Si no lo cambias, llega los **lunes a las 09:00**, hora de tu país. Si tienes varios, cuenta el principal, que es el primero que elegiste.
- **Hoy sale un disco**, el mismo día y a la misma hora. Para esto hay que [conectar Muspy](../discos).

## Cambiar el día y la hora

Envía `/config` y pulsa **🔔 Avisos**. También puedes escribirlo:

| Quiero… | Envía |
|---|---|
| Ver cómo lo tengo | `/notify` |
| Recibirlo a las 20:30 | `/notify 20:30` |
| Recibirlo los viernes | `/notify day 5` |
| Dejar de recibirlo, o volver a activarlo | `/notify toggle` |

Los días van del 1 (lunes) al 7 (domingo).

{{< callout type="info" >}}
En los países con varios horarios se usa el de la zona principal: en España, el de la península; en Estados Unidos, el de Nueva York.
{{< /callout >}}
