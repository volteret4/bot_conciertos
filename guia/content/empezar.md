---
title: Primeros pasos
weight: 1
---

Solo necesitas Telegram y el enlace del bot que te han pasado. Al bot se le habla con botones y con mensajes que empiezan por `/`, llamados comandos. Escribe `/` en el chat y verás los principales.

{{% steps %}}

### Abre el bot

Pulsa el enlace que te han pasado y luego **Iniciar**. Si no ves ese botón, envía `/start`.

### Elige tu país

Envía `/setup` y pulsa tu país. El bot te preguntará también si quieres avisos, qué día y a qué hora.

¿Tu país no aparece, o quieres conciertos de varios? Añádelo por su nombre:

```
/addcountry Francia
```

### Añade artistas

Envía `/artistas`, pulsa **➕ Añadir** y escribe el nombre.

Si hay varios con ese nombre, el bot te deja elegir.

¿No sabes por quién empezar? Envía `/listas` y elige una [lista conocida](../artistas/listas).

¿Son muchos? No los escribas a mano: mira [cómo traerlos de otro sitio](../artistas).

### Pide los conciertos

Envía `/conciertos` y pulsa **📋 Ver mis conciertos**.

A partir de aquí no tienes que hacer nada: te llegará un [resumen cada semana](../avisos).

{{% /steps %}}

{{< callout type="info" >}}
El bot busca por nombre, así que a veces se cuela un grupo tributo u otro artista que se llama igual. Abre el enlace del concierto antes de comprar.
{{< /callout >}}

## Varios países

El primero que elijas es el principal: los avisos llegan a su hora.

| Quiero… | Envía |
|---|---|
| Ver mis países | `/mycountries` |
| Añadir uno | `/addcountry Portugal` |
| Quitar uno | `/removecountry` |
| Quedarme solo con uno | `/country ES` |

Para quedarte solo con uno se usa su código de dos letras, que sale en `/mycountries`.

## Y después

{{< cards cols="2" >}}
  {{< card link="../discos" title="Recibe los discos nuevos" icon="music-note" >}}
  {{< card link="../conciertos" title="Añade los conciertos de Songkick" icon="ticket" >}}
{{< /cards >}}
