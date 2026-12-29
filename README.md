# tumtumpá

Bot de Telegram que te avisa de los conciertos y los discos nuevos de tus artistas.

**[Instalación](#instalación)** · **[Uso](#uso)** · [Documentación](https://volteret4.github.io/docs/proyectos/bot_conciertos/)

**[Guía de uso](https://volteret4.github.io/bot_conciertos/)** · **[Mover tus artistas](https://volteret4.github.io/bot_conciertos/artistas/)** · [Montar tu propio bot](docs/INSTALACION.md)

## Funcionalidades

- **Conciertos**: busca en Ticketmaster y Resident Advisor los de tus artistas en uno o varios países.
  En España, también en Conciertos.Club y EscenaenSevilla, con muchas salas pequeñas.
- **Songkick**: añade los conciertos de los artistas y ciudades que sigas allí.
- **Discos nuevos**: conecta tu cuenta de Muspy y recibe un aviso el día que salen.
- **Resumen semanal**: el día y a la hora que quieras. Por defecto, los lunes a las 09:00 de tu país.
- **Calendario**: descarga un `.ics` o envía los eventos a Google Calendar o a un servidor CalDAV
  (Radicale).
- **Listas conocidas**: éxitos por década, premios, estilos y críticos para empezar a seguir artistas.
- **Importar artistas**: desde ListenBrainz, Muspy, Resident Advisor (ra.co) o un `.txt`.
- **Ficha de cada artista**: géneros, año de formación y vídeos de YouTube.

## Uso

En la **[guía](https://volteret4.github.io/bot_conciertos/)** está todo explicado paso a paso, sin tecnicismos: cómo empezar, los comandos y cómo
conectar Muspy, Songkick o tu calendario.

En **[Mover tus artistas](https://volteret4.github.io/bot_conciertos/artistas/)** están las formas de traer los que ya sigues o escuchas en Spotify,
Last.fm, ListenBrainz, Discogs, RateYourMusic o tu carpeta de música, según adónde quieras llevarlos.

El bot no es público: para usarlo necesitas el enlace de quien lo lleva.

## Instalación

Para montar el tuyo necesitas Docker, un bot de Telegram y una clave de Ticketmaster:

```bash
git clone https://github.com/volteret4/bot_conciertos.git && cd bot_conciertos && cp .env.example .env
```

El resto de los pasos está en la guía de instalación:

- **[Instalación](docs/INSTALACION.md)**: claves, Docker, systemd y trabajos programados.
- **[Herramientas](docs/EXTRAS.md)**: scripts para mover artistas entre servicios, incluidos los que piden
  una cuenta de pago de Spotify o Last.fm.
- **[Referencia de uso](docs/USO.md)**: todos los comandos y fuentes en una página.
