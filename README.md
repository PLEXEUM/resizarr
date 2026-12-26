# Resizarr

**Automatically replace oversized movies in Radarr and seasons in Sonarr with smaller releases — no quality compromises, full automation.**

Resizarr scans your Radarr library for movies that exceed your size rules, finds smaller compatible releases, and lets you (or auto-approves) grab the smaller one and replace the old file — all with one click or fully automated.

---

## ✨ Features

- **Smart size-based scanning** — Finds any smaller release that saves space
- **Sonarr support** — Replaces large seasons with smaller season packs, with their own rules
- **Universal tracker support** — Works with PixelHD, Beyond-HD, Aither, HDBits, and any tracker using numeric torrent IDs
- **Safe replacement** — The old movie file stays in place until the smaller one has finished downloading. If the download fails, you still have your movie
- **Pending Approvals UI** — Review, approve single or batch replacements with full details
- **Manual + Auto mode** — Choose per-scan or set rules for hands-off operation
- **Cancel button + real-time progress** — Stop a running scan anytime
- **Download progress** — See how far each replacement is, how long it still takes, and which downloads are stuck. The numbers come from Radarr and Sonarr, so it works with any download client
- **Logs viewer** — Auto-refresh, filter, download, and clear logs
- **Clear buttons** — Quickly clear pending list or run history
- **Docker-ready** — One-command deploy with persistent SQLite database
- **Quality downgrade bypass** — Works even when Radarr says the new release is lower quality
- **Radarr Custom Format support** — Automatically respects your Radarr exclusion formats (Exclude WEBRIP, Exclude Extras, etc.)

---

## How It Works

1. You run a scan (manual or scheduled)
2. Resizarr checks every movie against your size rules
3. Resizarr fetches your Radarr Custom Formats and filters out any releases matching your exclusions
4. It asks Radarr for smaller releases
5. Matching candidates are saved to the **Pending Approvals** table
6. You review and click **Approve** (or enable auto-approve)
7. Resizarr:
   - Asks Radarr to download that exact release, while the old file stays in place
   - Waits for the download to finish
   - Tells Radarr to import it, even if it is a lower quality. Radarr then removes the old file (to its recycle bin, if you set one up)
8. If the download fails or is removed, the old file is kept and the replacement is marked as failed

Downloads need free space next to your existing library until they are imported.

### Seasons (Sonarr)

Sonarr is optional. Add it under **Settings**, then choose **Seasons (Sonarr)** on the Rules page to set its rules.

- Sizes are **per episode**, so one rule works for short and long seasons.
- Only complete seasons are scanned. Specials, seasons with missing episodes and seasons that are still airing are skipped.
- Series with the type **Anime** in Sonarr are skipped, because Sonarr searches those episode by episode, which can take 20 minutes per season.
- A season is replaced with one season pack for exactly that season. Single episodes and multi-season packs are not used.
- As with movies, the current episodes stay in place until the pack has been downloaded. Episodes that are missing from the pack, or not smaller, are kept.

---

**Supported Trackers**: PixelHD, Beyond-HD, Aither, HDBits, and any tracker with a numeric torrent ID in the URL.

---

## Tech Stack

- **Backend**: FastAPI + Python
- **Frontend**: HTMX + Tailwind CSS (no heavy JS framework)
- **Database**: SQLite (single file, zero config)
- **Scheduler**: APScheduler (for future auto-scans)
- **Container**: Docker + Docker Compose
- **Radarr Integration**: Direct API calls with full error handling

---

## Quick Start (Docker)

```bash
# 1. Clone the repo
git clone https://github.com/PLEXEUM/resizarr.git
cd resizarr

# 2. Start the app
docker-compose up -d

# 3. Open the dashboard
# → http://localhost:7227
```

### First-time Setup

1. Go to the **Config** section in the dashboard
2. Enter your Radarr and/or Sonarr URL and API key
3. Set your size rules (target threshold, operator, excluded extensions, etc.)
4. All settings are saved automatically in SQLite

The app will be available at `http://localhost:7227` (or whatever port you set in docker-compose.yml).

---

## Usage

- **Dashboard** — Overview, run history, quick scan button
- **Pending Approvals** — Review and approve replacements
- **Logs** — Real-time logging with auto-refresh
- **Run a scan** — Click the big Scan button (dry-run mode available)

---

## Screenshots

(Coming soon)

---

## Roadmap / Wishlist

Current status: Fully functional and production-ready

Planned next features:

- Auto-approve rules (seeders, release age, % size savings, IMDb score)
- Discord / Telegram notifications
- Replacement statistics dashboard (GB saved, average reduction, etc.)
- Dry-run CSV export + scheduled reports
- Advanced scanner filters (exclude tags, minimum savings threshold)
- Scheduled scans via APScheduler

---

## Contributing

Pull requests are welcome! Feel free to open an issue for feature requests or bugs.

---

## License

MIT License — see LICENSE for details.

---

Made with ❤️ for the Plex/Radarr community.