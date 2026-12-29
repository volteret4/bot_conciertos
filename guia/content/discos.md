---
title: Discos nuevos
weight: 3
---

Los discos nuevos vienen de [Muspy](https://muspy.com/), una web gratuita que vigila los lanzamientos de los artistas que sigues. Hay que conectarla una vez.

{{% steps %}}

### Crea una cuenta en Muspy

Regístrate en [muspy.com](https://muspy.com/). Usa una contraseña que no tengas en ningún otro sitio: el bot la guarda sin cifrar.

### Busca tu user ID

Es el código que identifica tu cuenta. Entra en muspy.com, busca el icono naranja de RSS y copia su enlace. Se parece a este, y tu user ID es lo que va detrás de `id=`:

```
https://muspy.com/feed?id=abcd1234
```

### Conéctala al bot

En tu chat privado con el bot, nunca en un grupo, envía `/muspy` y pulsa **🔑 Conectar mi cuenta**. Te pedirá el correo, la contraseña y el user ID.

### Pasa tus artistas

Envía `/artistas`, pulsa **🔄 Traer o enviar artistas** y elige:

- **📤 Enviar a Muspy**: envía a Muspy los artistas que sigues en el bot y aún no están allí. Si alguno no entra a la primera, el bot insiste solo durante unas horas. Al terminar te dice cuáles se han quedado fuera.
- **📥 Traer de Muspy**: trae al bot los que sigues en Muspy.

{{% /steps %}}

Los discos saldrán en tu resumen semanal. Para verlos cuando quieras, envía `/muspy` y pulsa **💿 Nuevos lanzamientos**.

## Si algo falla

- **El resumen dice «Muspy no está conectado»**: repite el tercer paso.
- **No sale ningún disco**: comprueba que sigues a tus artistas en Muspy, y no solo en el bot.
