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

<div class="hx:mb-10">
{{< hextra/hero-button text="Empezar" link="empezar" >}}
</div>

<div class="flujo">

```mermaid
%%{init: {"look": "handDrawn", "flowchart": {"nodeSpacing": 14, "rankSpacing": 60, "curve": "basis"}}}%%
flowchart LR
  LB("🎧 ListenBrainz<br>tus artistas"):::opcional
  LI("📄 Tu música<br>o una lista"):::opcional
  TM("🎟️ Ticketmaster<br>giras grandes"):::fija
  RA("🪩 Resident Advisor<br>electrónica"):::fija
  CC("🎸 Conciertos.Club<br>salas de España"):::fija
  ES("💃 EscenaenSevilla<br>Sevilla"):::fija
  SK("🎤 Songkick<br>más conciertos"):::opcional
  MU("💿 Muspy<br>discos y artistas"):::opcional
  BOT(("🤖<br>tumtumpá")):::bot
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

  classDef fija fill:#bbf7d0,stroke:#15803d,color:#14532d,stroke-width:2px
  classDef opcional fill:#fef3c7,stroke:#b45309,color:#78350f,stroke-width:2px,stroke-dasharray:6 4
  classDef bot fill:#c7d2fe,stroke:#4338ca,color:#312e81,stroke-width:3px,font-size:20px
  classDef aviso fill:#fecdd3,stroke:#be123c,color:#881337,stroke-width:2px
```

<p class="leyenda"><span class="fija">Funciona solo</span> <span class="opcional">Opcional: lo conectas tú</span></p>
</div>

<p class="nota">Para enterarte de los discos hace falta <a href="discos">conectar Muspy</a>, que es gratis.</p>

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
  .nota { margin: 0 auto 2.5rem; text-align: center; }
  .nota a { text-decoration: underline; }
  /* En oscuro, el fondo asoma entre el rayado y no deja leer: se rellena */
  .dark .flujo .rough-node .label-container path:first-child { stroke-width: 9px !important; stroke-dasharray: none !important; }
  .flujo .mermaid { display: flex; justify-content: center; margin: 0; background: none; }
  .flujo .mermaid svg { width: 100%; height: auto; }
  .leyenda { display: flex; flex-wrap: wrap; justify-content: center; gap: .5rem; margin: .75rem 0 1.25rem; font-size: .875rem; }
  .leyenda span { padding: .15rem .75rem; border-radius: 99px; border: 2px solid; }
  .leyenda .fija { background: #bbf7d0; border-color: #15803d; color: #14532d; }
  .leyenda .opcional { background: #fef3c7; border-color: #b45309; border-style: dashed; color: #78350f; }
  @media (prefers-reduced-motion: reduce) { .flujo .mermaid path { animation: none !important; } }
</style>
