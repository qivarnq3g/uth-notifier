# Accessibility statement

UTH Notifier aims to make public university notices, student activity alerts,
documentation, and contribution workflows usable for all students and
contributors, including people who rely on screen readers, keyboard navigation,
text scaling, or high-contrast displays.

## Scope and supported features

- Telegram bot (`@uth_notifier_bot`): notifications and menus are delivered as
  structured Vietnamese text with explicit labels, slash commands (`/start`,
  `/settings`, `/events`, `/latest`, `/portal_history`, `/pages`, `/feedback`,
  `/help`), and standard Telegram keyboard buttons. Information is conveyed in
  text rather than color or decorative icons alone, allowing mobile and desktop
  Telegram clients to expose messages to assistive technologies such as
  TalkBack, VoiceOver, NVDA, and JAWS.
- UTH Portal notices: official notices fetched from `portal.ut.edu.vn` include
  normalized inline text inside Telegram messages and `/portal_history`, in
  addition to official PDF attachments from `daotao.ut.edu.vn` when available.
- Edge donation result pages (`/donate/return` and `/donate/cancel`): served by
  `apps/edge-worker` as minimal semantic HTML (`<html lang="vi">`, responsive
  viewport metadata, `<main>`, `<h1>`, and `<p>`) without custom scripts or
  fixed color overrides, supporting browser zoom, font scaling, and system
  themes.
- Project documentation: `README.md` and guides in `docs/` use semantic
  Markdown headings, structured tables, and descriptive `alt` text for
  screenshots.

## Known limitations

- Upstream attachments and social media images: official PDF files from UTH
  Portal and graphics posted on public Facebook pages are authored by third-party
  university units and student organizations. Scanned image-only PDFs or text
  embedded inside images may not be readable by screen readers when the source
  does not provide selectable text or a full text caption.
- Third-party platforms: client rendering, keyboard shortcuts, and screen-reader
  behavior inside Telegram apps and the optional external payOS checkout page
  are controlled by those providers.
- Static VietQR images: when optional static VietQR donation images are enabled,
  QR graphics cannot be read directly by screen readers; text transfer details
  or payment links should be used as text alternatives where configured.
- Conformance status: no formal third-party WCAG conformance audit has been
  performed.

## Contributor expectations

When changing user-facing messages, web endpoints, or documentation:

- Keep Telegram messages clear, concise, and understandable as plain text
  without relying on visual layout, color, or decorative symbols to convey
  meaning.
- Preserve semantic HTML (`lang`, landmark elements, heading hierarchy, and
  readable text) on endpoints rendered by `apps/edge-worker`.
- Provide descriptive `alt` text for any new screenshots or images in
  documentation and maintain logical heading levels.

## Reporting accessibility barriers

If you run into an accessibility barrier in the bot, web endpoints, or
documentation, please let us know through either channel:

- Open a GitHub issue at https://github.com/qivarnq3g/uth-notifier/issues using
  the Bug report form and selecting the Accessibility component.
- Send a message through `/feedback` in `@uth_notifier_bot`
  (https://t.me/uth_notifier_bot).

When reporting a barrier, describe what you were trying to do, where it
occurred (bot command, message, web route, or document), and the device, client,
or assistive technology you used. Do not include secrets, tokens, or sensitive
personal data.
