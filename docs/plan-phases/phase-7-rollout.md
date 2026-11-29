# Phase 7 — Roll-out

Sequencing plan for a phase §9 does not have: getting the first groups to run the program. Written
before any code, and revised in place if a PR proves part of it wrong — an entry that turned out to
be mistaken is more useful corrected than deleted.

---

## Context

**Status: preliminary; agreed in outline with Ivan, starts after phase 6.** Phase 6 makes v1 safe to rely on;
nothing makes anybody run it. This phase is the work between a release that is ready and a handful
of groups using it, and the feedback loop with them.

The budget is **zero money** (Ivan): GitHub Pages, GitHub Discussions, GitHub Releases and ghcr.io,
nothing paid. A domain is optional and comes last, if ever. Like the rest of the project, the work
is done with coding agents and is part of that exercise.

Phase 7 ends when:

*Five independent groups that the project does not run have founded a group, added items and kept
it running for a month, and each one has been asked what got in its way.*

### Who it is for

**Long-running computers (Ivan).** Any machine that stays on and online for days at a time: a
home server or NAS, a Raspberry Pi or mini PC, a desktop that is never switched off, a cloud VM. The
audience is people who already keep such a machine running. What is not a target is a node that
comes and goes — a laptop that sleeps, travels and changes networks: a group of those churns
availability, custody and emergency copies, and makes the group worse for everybody else. The site,
README and demo say so plainly, and nothing in this phase is built for an occasional node.

### The problem this phase solves

Most self-hosted programs need one curious person: `docker run`, and it is useful. distlib is
useful only to a **group** — one enthusiast has to persuade two to five friends to run a node, and
every extra person who has to say yes divides the chance it happens. So this phase optimises two
moments above everything else:

1. **Trying it alone** — judging the program in five minutes on the machine one would run it on, before asking
   anybody.
2. **Inviting friends** — one person founds, the others paste one thing and are in.

What exists today, read against those two moments:

| Moment | Today | Friction |
|---|---|---|
| Try it alone | Build from source, or the image; two data dirs by hand (README quickstart) | Seven steps, TOML edits, and an empty library at the end. |
| Found a group | `[consensus] core` written by hand, identical on every founder | A group of one core node works, but the founder still edits TOML to list itself. |
| Admit a friend | Friend runs `whoami`, sends the id; a member runs `admit`, then `ticket`; friend runs `join`, `run` | Two round trips, all on the CLI. The UI cannot do it. |
| Find the project | The name `distlib` is already a well-known Python packaging library | Search results, package names and "the Python thing?" |

### Positioning — decided in discussion

- **The name is Fellary** — *fellow(ship)* + *(libr)ary* (Ivan). Free on crates.io; the GitHub
  account `fellary` is a dormant user (one repo, 2018), so the repository stays
  `izderadicka/fellary` and the image `ghcr.io/izderadicka/fellary`. An org can come later;
  GitHub redirects a moved repository.
- **The protocol is renamed with it (Ivan):** nobody runs a group yet, so group ids, item ids and
  signatures change now, while it is free, rather than carry `distlib` in every signature forever.
- **Legitimate collections lead the framing.** "Share books and video in a closed group with no
  server" reads as a private piracy tool and draws the wrong users, hostile comments and legal
  attention. The site and README talk about DRM-free purchases, family media and home video,
  public-domain libraries, a club's archive.
- **Two pitches are tested, not argued:** *a library your friends keep together* (the media
  angle), and *your friends' servers are your off-site backup, and the system proves they hold your
  files* (custody — for backup-minded self-hosters and data hoarders). Both lead the same site; the
  launch posts try each and the one that gets answers wins the front page.
- **The AI origin stays disclosed, below the pitch.** Honest disclosure, the design documents and
  the reviewed PR history are an asset with this audience, presented as engineering rather than as a
  disclaimer before the first sentence.

### Decided in discussion

- **Q1 — the rename comes after phase 6 (Ivan).** Phase 6 finishes and tags as distlib; 7a is the
  first work of this phase, so the release that is announced (7g) is Fellary's, under its new
  image name. Phase 6's tag is the hardened build, not the public launch.
- **Q2 — founding and inviting are done in the browser (Ivan).** Founding a group has to be easy
  and painless: nobody edits TOML or exchanges ids on a command line to found a group or join one.
  The ticket stays directions, not a credential (§4.3), so an invite is still two messages — the UI
  makes both a copy and a paste.
- **Q3 — the site is hand-written HTML, CSS and JavaScript, and it is fancy (Ivan).** No generator
  and no framework, but not plain either: it has to look cool, with animation that explains — see
  7e.

---

## Sub-phases

Each PR ends compiling, tested, and demonstrable by hand. One PR at a time, review before the next.
The PR counts are estimates.

### 7a — the rename to Fellary (2 PRs)

- **7a-1 — names, no protocol change.** Crate directories and names (`fellary-core`, …), the
  binary (`fellary`), the `FELLARY_*` environment variables, the Dockerfile and its labels, the
  image name in the release workflow, scripts, UI text and the documents. Historical documents
  (`distlib-plan.md`, reviews, deltas) keep the old name where they quote the past, and say once at
  the top that distlib is now Fellary. Existing data dirs keep working. **Acceptance:** `git grep
  -i distlib` finds only the protocol constants and the historical notes.
- **7a-2 — protocol tags.** Signing domains, hash tags (group id, item fingerprint, catalogue,
  availability, custody) and ALPNs move from `distlib.*` / `distlib/*` to `fellary.*` / `fellary/*`;
  the ticket prefix `distlib1` becomes `fellary1`. Every golden encoding test changes in this PR;
  a delta row records that existing groups are not readable. **Acceptance:** `git grep -i distlib`
  finds only the historical notes.

Ivan renames the repository in GitHub settings between the two, so 7a-2's links point at the new
name.

### 7b — founding and inviting in the browser (3 PRs)

The goal is the whole path, from a fresh node to a friend joined, without a file edited or a
command beyond starting the node.

- **7b-1 — `fellary found`.** Founds a group whose core is this node alone, writing its own core
  entry instead of asking for TOML; `run --found-group` with a hand-written core stays for groups
  that start with several voters. Promotion to core later is what exists today. This is the call
  7b-2's page makes. **Acceptance:** `init`, `found`, `ticket` on a fresh data dir, no file edited.
- **7b-2 — the first-run page.** The UI has no first-run page yet. A node in no group opens on one
  instead of the library, with two choices: *Found a group* (pick the group settings that
  matter — replicas, minimum pledge — with the defaults explained, then this node's own pledge) or
  *Join a group* (show this node's id to send to a member, paste the ticket they send back, see
  "waiting to be admitted", then "joined"). **Acceptance:** an e2e test founds a group from a fresh
  node through the browser alone.
- **7b-3 — invite from the UI.** The UI has no members page yet; one is added, listing members, and
  with *Invite*: paste the friend's id (or the line `whoami` prints), name them, admit, and copy the
  ticket to send back. **Acceptance:** an e2e test founds, invites and joins a second node through
  the browser alone.

### 7c — try it alone (1 PR)

- **7c-1 — the demo.** `demo/compose.yaml` starts three nodes on one machine, founds the group,
  admits the other two, pledges and adds a few public-domain items (Project Gutenberg
  books, a LibriVox audiobook, a short public-domain film), then prints the link to each node's UI.
  It runs on the machine the visitor would use for real, and sets a small `min_pledge_bytes` in
  its own `[group]` section (founders can already set it), so the three nodes fit on one disk.
  One command, about five minutes, nothing to configure. The same script feeds 7e's screenshots.
  **Acceptance:** on a clean machine with Docker, `docker compose up` ends with three UIs showing the
  same library and an item downloadable from each.

### 7d — the README as a front door (1 PR)

- **7d-1.** One sentence on what Fellary is; a screenshot; the demo command; the Docker quickstart;
  *why not Syncthing, Nextcloud, Calibre-web or BitTorrent* in a short paragraph each; what a node
  needs (a computer that stays on, with disk to pledge — not a laptop that comes and goes); what v1
  supports (6f's measured size) and what it does not. Build from source, the full CLI walk-through
  and the AI usage section move below, or to the site.

### 7e — the website on GitHub Pages (3 PRs)

- **7e-0 — the logo and the mascot.** Personality, as the Octocat gives GitHub and Ferris gives
  Rust. Proposed: **a hedgehog carrying books on its spines** — every spike keeps a copy, which is
  custody as a character; homely and burrow-dwelling without borrowing Tolkien's imagery; nobody's
  mascot yet. Alternatives: a ring of book spines leaning on each other, a lantern passed between
  hands, an "F" built from books on a shelf. Two forms: the full mascot for the site, README and
  posts, and a reduced mark that reads at 16 px for the favicon, the GitHub avatar and app icons.
  Hand-drawn SVG, no budget, and drawn so 7e-1 can animate it. Two or three sketches go to Ivan
  before one is finished.
  **Chosen: the hedgehog (Ivan).** Its origin story is true and goes on the site's About page: it is
  modelled on the hedgehogs that come to Ivan's garden at night and eat the cat food on the
  terrace — cute, liked, and leaving something behind. Ivan's photos of them are the reference for
  the sketches. What the mascot stands for, and what the group is:
  - **a common interest** — they come for the same thing, and share it;
  - **beings together** — a group, not a crowd of strangers;
  - **each one independent** — its own keypair, its own node, its own life;
  - **working together** — every one keeps copies for the others;
  - **trusted and liked** — welcome guests, not anonymous peers;
  - **long term** — they come back night after night, as the library is kept year after year;
  - **building together** — it is not perfect at the start, and does not pretend to be; with what
    everybody brings, it grows richer, more useful and more delightful over time — the library one
    item at a time, and the program one contribution at a time. **Acceptance:** the mark is legible at 16 px and in both themes.
- **7e-1 — the site.** `site/`, published at `izderadicka.github.io/fellary` by a workflow on
  pushes to master that touch it. Pages: the landing page (pitch, screenshot, demo command, the two
  framings), *how it works* (membership log, custody, probes — told for a self-hoster, linking to
  the design), *get started* (the demo, a real group, Docker, binaries), the founding guide and
  runbook from 6g-6, an FAQ (what it is not, legal use, the AI origin, why no central server) and
  a link to Discussions.
  **Fancy, by hand (Q3).** Hand-written HTML, CSS and a little vanilla JavaScript, no build step and
  no framework. Animation that explains rather than decorates: a hero where nodes join a ring and
  an item's copies spread to its custodians; a node dropping out and the next custodian picking its
  copy up; a probe going out and coming back red; sections that reveal on scroll. Inline SVG with
  CSS animations, a few lines of JavaScript where scroll or timing needs it. Under
  `prefers-reduced-motion` everything is still and still makes sense. Light and dark, readable on a
  phone, fast on a slow connection, no tracking, fonts served from the site itself. The hero's
  custody animation can be the mascot collecting an item's copies. A press page holds 7g's kit.
- **7e-2 — screenshots that stay true.** A Playwright script, beside the UI's e2e tests, drives the
  demo cluster and writes the site's screenshots and a short GIF, so a UI change is a re-run rather
  than a stale picture.

### 7f — a place to talk (1 PR)

- **7f-1.** GitHub Discussions on (Ivan, in settings), with categories for questions, groups
  running Fellary, and ideas; issue templates for bugs (version, platform, `fellary status`) and
  for "what got in your way"; `CONTRIBUTING.md` saying how the project is built with agents and how
  a change is reviewed; `SECURITY.md` with a private reporting route. A Matrix room only if Ivan
  wants to staff it.

### 7g — the launch (no code; drafts in `docs/launch/`)

#### The PR strategy — simple, and the same everywhere

- **One message,** the first line of the README, the site's hero and every post:
  *Fellary — a library you and your friends keep together. No server, no company, no account.*
  Raft and custody are for whoever clicks, not for the first sentence.
- **Two stories, kept apart.** For self-hosters, the problem: friends sharing their collections
  without a central server or a company, and the program checking that everybody holds what they
  promised. For developers, the making: one person and coding agents building a real distributed
  system — Raft, peer to peer, signed membership, hundreds of reviewed PRs, a design document and
  its deltas — what worked and what did not. Most AI-built projects are toys; this one shows its
  work, which also answers "was this vibe-coded?" before it is asked. Product posts go to
  self-hosters, the making to developers; mixed, each muddies the other.
- **A steady rhythm, not one big bang.** Before the launch, short progress notes in the iroh
  community and a building-in-public thread on Mastodon or Bluesky; launch week as below; after it,
  one post a month — a release note with a GIF, how a group uses Fellary, or an essay on building
  it with agents. The essays may travel further than the product.
- **A real voice.** First person, by Ivan, honest about what is rough. Every comment in a launch
  thread answered within the first day. No hype words — no "revolutionary", no "decentralised
  future" — only concrete claims: "survives a member disappearing", "proves your friends hold your
  files". The mascot signs every release note.
- **A kit, made once:** the logo and mascot, a 30-second GIF of the demo, three screenshots, a
  one-paragraph description and the one-line message, on the site's press page.
- **Measured by groups, not stars:** groups that post in Discussions, and their issues.

#### The order

Ordered so that each step's feedback is fixed before the next, larger audience sees it:

1. **Soft launch, the iroh community** (n0's Discord, its showcase): a warm, technical audience;
   collect the onboarding pain and fix it.
2. **A design post for This Week in Rust and r/rust:** the signed membership log folded the same
   on every node, custody by rendezvous hashing and probes — the engineering, not the product.
3. **v1 launch day:** a Show HN, and posts in r/selfhosted and r/DataHoarder — each with the demo
   command, the GIF, and its own framing (the library for the first two, custody for the third).
   Each community's current rules are read first; r/selfhosted's on AI-built projects especially.
4. **The selfh.st newsletter,** submitted on launch day.
5. **Later:** awesome-selfhosted, once the project is old enough for its listing rules; the app
   catalogues (Unraid, YunoHost, Umbrel, CasaOS) once the image and config are stable, each one
   install button for its own audience.

Each early group is talked to directly, and what got in its way is an issue. A short account of
how one group uses Fellary is worth more on the site than any feature list.

---

## Verification

Code PRs, as in phase 6: `cargo fmt --all`, `cargo clippy --workspace --all-targets --all-features
-- -D warnings`, `cargo test-all`, and for UI PRs `npm run check`, `npx vitest run` and
`npm run e2e`. 7c and 7e are also checked by hand on a clean machine. The site is checked at phone
width and in both themes, and its links by a link checker in its workflow.

At the end of the phase: the five groups of the acceptance, and what each said, recorded here.
