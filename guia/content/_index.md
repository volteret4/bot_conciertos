---
title: tumtumpá
layout: hextra-home
---

{{< hextra/hero-headline >}}
  Que no se te escape un concierto
{{< /hextra/hero-headline >}}

<div class="hx:mt-4 hx:mb-8">
{{< hextra/hero-subtitle >}}
  tumtumpá es un bot de Telegram. Le dices qué artistas te gustan y te avisa de sus conciertos y de sus discos nuevos.
{{< /hextra/hero-subtitle >}}
</div>

<div class="flujo">

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 14, "rankSpacing": 60, "curve": "basis"}}}%%
flowchart LR
  LB("ListenBrainz"):::opcional
  LI("📄 Tu música o una lista"):::opcional
  TM("Ticketmaster"):::fija
  RA("Resident Advisor"):::fija
  CC("Conciertos.Club"):::fija
  ES("EscenaenSevilla"):::fija
  SK("Songkick"):::opcional
  MU("Muspy"):::opcional
  BOT@{ img: "/bot_conciertos/tumtumpa.png", label: "tumtumpá", pos: "b", w: 120, h: 120, constraint: "on" }
  CO("🔔 Conciertos<br>cada semana"):::aviso
  DI("🆕 Discos nuevos<br>el día que salen"):::aviso
  CA("📅 Tu calendario"):::opcional

  TM e1@--> BOT
  RA e2@--> BOT
  CC e3@--> BOT
  ES e4@--> BOT
  LB e5@-.-> BOT
  LI e6@-.-> BOT
  SK e7@-.-> BOT
  MU e8@-.-> BOT
  BOT s1@==> CO
  BOT s2@==> DI
  BOT s3@-.-> CA

  e1@{animate: true}
  e2@{animate: true}
  e3@{animate: true}
  e4@{animate: true}
  e5@{animation: slow}
  e6@{animation: slow}
  e7@{animation: slow}
  e8@{animation: slow}
  s1@{animation: fast}
  s2@{animation: fast}
  s3@{animation: slow}

  classDef fija fill:none,stroke:#16a34a,stroke-width:2px
  classDef opcional fill:none,stroke:#d97706,stroke-width:2px,stroke-dasharray:6 4
  classDef bot fill:none,stroke:none,font-size:20px
  class BOT bot
  class TM icono-ticketmaster
  class RA icono-ra
  class CC icono-conciertosclub
  class ES icono-escenaensevilla
  class LB icono-listenbrainz
  class SK icono-songkick
  class MU icono-muspy
  classDef aviso fill:none,stroke:#e11d48,stroke-width:2px
```

<p class="leyenda"><span class="fija">Funciona solo</span> <span class="opcional">Opcional: lo conectas tú</span></p>
</div>

<p class="nota">Para enterarte de los discos hace falta <a href="discos">conectar Muspy</a>, que es gratis.</p>

<div class="empezar">
{{< hextra/hero-button text="Empezar" link="empezar" >}}
</div>

{{< hextra/feature-grid cols="3" >}}
  {{< hextra/feature-card link="empezar" title="Primeros pasos" icon="play" subtitle="Elige país, añade artistas y pide tus primeros conciertos." >}}
  {{< hextra/feature-card link="artistas" title="Mover tus artistas" icon="refresh" subtitle="Trae los que ya sigues o escuchas en Spotify, Last.fm, Discogs…" >}}
  {{< hextra/feature-card link="avisos" title="Avisos" icon="bell" subtitle="Cambia el día y la hora de tu resumen semanal." >}}
  {{< hextra/feature-card link="discos" title="Discos nuevos" icon="music-note" subtitle="Conecta Muspy y entérate el día que salen." >}}
  {{< hextra/feature-card link="conciertos" title="Conciertos y Songkick" icon="ticket" subtitle="Dónde busca el bot y cómo añadir más." >}}
  {{< hextra/feature-card link="calendario" title="Calendario" icon="calendar" subtitle="Lleva los conciertos y los discos a tu calendario." >}}
{{< /hextra/feature-grid >}}

<div class="hx:mt-10"></div>

El bot no es público: para usarlo necesitas el enlace que te haya pasado quien lo lleva.

<style>
  .flujo { width: 100%; max-width: 52rem; margin: 0 auto; }
  [class*="icono-"] .nodeLabel p { padding-left: 28px; background: left center / 20px no-repeat; }  /* sin .flujo: Mermaid mide fuera de él */
  .icono-ticketmaster .nodeLabel p { background-image: url(iconos/ticketmaster.png); }
  .icono-ra .nodeLabel p { background-image: url(iconos/ra.png); }
  .icono-conciertosclub .nodeLabel p { background-image: url(iconos/conciertosclub.png); }
  .icono-escenaensevilla .nodeLabel p { background-image: url(iconos/escenaensevilla.png); }
  .icono-listenbrainz .nodeLabel p { background-image: url(iconos/listenbrainz.png); }
  .icono-songkick .nodeLabel p { background-image: url(iconos/songkick.png); }
  .icono-muspy .nodeLabel p { background-image: url(iconos/muspy.png); }
  .flujo .image-shape, .flujo .image-shape .label * { background: none !important; }
  .flujo .image-shape rect { fill: none !important; stroke: none !important; }
  .empezar { margin: 0 auto 2.5rem; text-align: center; }
  .nota { margin: 0 auto 1.5rem; text-align: center; }
  .nota a { text-decoration: underline; }
  .flujo .mermaid { display: flex; justify-content: center; margin: 0; background: none; }
  .flujo .mermaid svg { width: 100%; height: auto; }
  .leyenda { display: flex; flex-wrap: wrap; justify-content: center; gap: .5rem; margin: .75rem 0 1.25rem; font-size: .875rem; }
  .leyenda span { padding: .15rem .75rem; border-radius: 99px; border: 2px solid; }
  .leyenda .fija { border-color: #16a34a; }
  .leyenda .opcional { border-color: #d97706; border-style: dashed; }
  @media (prefers-reduced-motion: reduce) { .flujo .mermaid path { animation: none !important; } }
</style>
