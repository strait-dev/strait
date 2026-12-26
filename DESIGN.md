# Strait Design Context

Voice, visual direction and brand tokens for the dashboard and the docs. Read it before you design a screen, pick
a color or write interface text. For what Strait does, read [`README.md`](README.md).

## Product

Durable workflows for AI agents and humans. That line is the tagline: use it as written.

## Audience

Developers who build workflows, background jobs and AI agents, and cannot lose work when a process dies. They evaluate tools quickly, care about developer experience, and expect production-grade reliability from day one. They read docs, try the quickstart, and judge the product in the first session.

## Brand voice

Technical, confident, calm.

Strait speaks with authority but never condescends. It assumes you're competent. Copy is direct and precise: no marketing fluff, no exclamation marks, no empty promises. When something is complex, it explains clearly. When something is simple, it stays out of the way.

## Interface feel

Clean and focused, with calm surfaces and depth on demand. The UI should feel like a well-maintained control room: quiet when everything is running, informative when you need to investigate, and fast to navigate. Information density is earned through hierarchy, not clutter.

## Visual references

- Linear: minimal chrome, purposeful use of color, information-dense without feeling crowded
- Vercel: dark-first, precise spacing, typographic confidence
- Resend: warm accents on dark backgrounds, developer-focused but not cold

## Anti-references

- Generic admin templates with no personality or craft
- Enterprise dashboards drowning in blue gradients and tiny illegible text
- Consumer apps with rounded everything, pastel colors, and playful illustrations
- Template landing pages with purple-cyan gradients and "hero metric" layouts

## Brand

| Color | Value | Use |
|---|---|---|
| Strait Orange | `#FE5722` | The logo, the main action, running work, about one highlight per view |
| Black | `#0A0A0A` | Text, and all text on orange: white on orange is only 3.2:1 |
| White | `#FFFFFF` | Text on dark, the light background |
| Orange as text | `#C2380B` on white, `#FF7A4D` on dark | Links and accents. `#FE5722` is a fill |

- **Logo:** white on black by default; black on orange, black on white and orange on black are also right. Never white on orange.
  Keep a quarter of the mark's height empty on every side. The wordmark is a drawing: never retype it in a font.
- **Files:** `apps/docs/logo/` has the logo, `.github/` the README banners and the social preview.

## Design system

The dashboard uses [`@setluca/ui`](https://ui.setluca.com). Its tokens are set to the brand in
[`apps/app/src/styles.css`](apps/app/src/styles.css), which is the source for every color, size and type step.
Take a token or a component from there before you make a new one.

- **Fonts:** Inter for text, Geist Mono for code, ids and numbers that line up.
- **Icons:** Hugeicons.
- **Status:** each run state has one color, and always an icon or a word with it. An error is pinker than the brand
  orange, so the two are never confused. What waits for a person is yellow.
- **Themes:** light and dark are equal. Check both.
