<div align="center">

<img src="docs/banner.svg" alt="Tube — local video and audio downloader" width="100%" />

<br />

[![Python 3.12+](https://img.shields.io/badge/python-3.12%2B-c9f24d?style=flat-square&labelColor=0d0f13&logo=python&logoColor=c9f24d)](#requirements)
[![FastAPI](https://img.shields.io/badge/backend-fastapi-c9f24d?style=flat-square&labelColor=0d0f13)](#how-it-works)
[![React 19](https://img.shields.io/badge/frontend-react%2019-c9f24d?style=flat-square&labelColor=0d0f13&logo=react&logoColor=c9f24d)](#how-it-works)

**Download video and audio straight to your own disk.** No account, no cloud, no telemetry.

[Quick start](#quick-start) · [How it works](#how-it-works) · [Configuration](#configuration) · [Security](#security) · [Development](#development)

</div>

---

Tube is a small, self-hosted downloader. FastAPI runs the queue in the background and a
React UI drives it. Downloads are handled by [yt-dlp](https://github.com/yt-dlp/yt-dlp) and
[FFmpeg](https://ffmpeg.org/), files land in your `Videos` / `Music` folders, and job state
lives in a single SQLite file on the same machine.

## Highlights

- **Real format resolution** — presets are matched against the streams a video actually
  has, then merged into a compatible container. No silent re-encoding.
- **Video, audio and subtitles** — video, audio-only (MP3 / M4A / Opus / FLAC / WAV) and
  optional subtitle tracks.
- **Playlists and channels** — paste a playlist or channel link, pick the videos you want
  and queue them as one group. Each video resolves its own formats and lands in a folder
  named after the playlist by default; already-downloaded videos are skipped unless you
  ask otherwise. Channel sections (Videos, Shorts, ...) can be opened individually, a
  whole group can be canceled, retried or removed at once, and listings are capped at 500
  entries. Add `%(playlist_index)s` to the filename template to number files in playlist
  order.
- **Live queue over WebSocket** — speed, ETA, cancel and retry, pushed from the server.
- **Resumable** — canceled or crashed downloads keep their partial file; retry continues
  from where it stopped.
- **Verified output** — a job only counts as completed when the file exists inside the
  output directory and is non-empty.
- **Bounded by design** — 1–4 concurrent workers, configurable naming templates, history,
  stats and storage info in the UI.

## Requirements

- Linux
- Python 3.12+ and [uv](https://docs.astral.sh/uv/)
- [yt-dlp](https://github.com/yt-dlp/yt-dlp) and FFmpeg on `PATH`
- Recommended for YouTube: [Deno](https://deno.com/). Recent yt-dlp needs a JavaScript
  runtime for full YouTube support; without one some formats are missing and downloads
  can be throttled ([details](https://github.com/yt-dlp/yt-dlp/wiki/EJS))
- Node.js only if you want to rebuild the frontend

```bash
sudo pacman -S yt-dlp ffmpeg     # Arch
sudo apt install yt-dlp ffmpeg   # Debian/Ubuntu
```

## Quick start

```bash
make run       # installs/builds what is missing, opens http://127.0.0.1:8765
```

`make` on its own does the same thing. The build step is skipped when `frontend/dist` is
already newer than the frontend sources, so Node is not needed once a current build
exists.

Useful flags:

```bash
make run ARGS="--port 9000 --no-browser"
```

### Where files go

| Kind  | Directory          |
| ----- | ------------------ |
| Video | `~/Videos/VidDwn`  |
| Audio | `~/Music/VidDwn`   |

Only directories inside the configured media roots may be used. Folder, filename
template, audio defaults, subtitles, network tuning, browser cookies and concurrency are
editable in Settings.

## How it works

```mermaid
flowchart LR
  UI["React UI"] -- "token + JSON" --> API["FastAPI"]
  API --> Q[("SQLite queue")]
  Q --> W["Download worker"]
  W --> Y["yt-dlp"]
  W --> F["FFmpeg"]
  W -- "progress events" --> WS["WebSocket"]
  WS --> UI
```

The request handler validates the URL and enqueues a job; workers do the subprocess work
outside the request cycle. Progress is published on an in-process event bus and streamed
to the UI, so the API stays responsive while downloads run.

## Configuration

Configuration comes from `VID_DWN_*` environment variables or a `.env` file in the repo
root. Every value is optional — see [`.env.example`](.env.example) for the full list.

| Variable                       | Default                   | Purpose                                    |
| ------------------------------ | ------------------------- | ------------------------------------------ |
| `VID_DWN_HOST` / `VID_DWN_PORT`| `127.0.0.1` / `8765`      | Where the local server listens             |
| `VID_DWN_DATA_DIR`             | `~/.local/share/vid-dwn`  | SQLite database, thumbnails and logs       |
| `VID_DWN_ALLOWED_MEDIA_ROOTS`  | `~/Videos`, `~/Music`, `~/Downloads` | Colon-separated roots the app may write into |
| `VID_DWN_MAX_CONCURRENT_DOWNLOADS` | `1`                   | Worker pool size (1–4)                     |
| `VID_DWN_MAX_COLLECTION_ENTRIES` | `500`                   | Max entries listed for a playlist or channel |
| `VID_DWN_YTDLP_PATH` / `VID_DWN_FFMPEG_PATH` | `PATH`       | Override the binary locations               |
| `VID_DWN_OPEN_BROWSER`         | `true`                    | Open the UI when the server starts         |

## Security

Tube binds to localhost. Every mutating API call needs a per-process capability token
injected into the served page, and the WebSocket authenticates with a first message (not
a query string). Host and origin checks reject unexpected callers. Media paths must stay
inside a configured media root.

The app is not meant to be exposed through a reverse proxy or to other machines.

## Development

```bash
make test      # pytest + ruff + frontend Vitest
make lint      # ruff + tsc
make build     # production frontend build
make clean     # remove frontend/dist and caches
```

Layout:

```
backend/    FastAPI app, domain logic, SQLite repositories, yt-dlp integration
frontend/   React + Vite + Tailwind UI
docs/       README assets
Makefile    install/build/run; rebuilds the frontend when it is stale
```

Backend tests use a fake `yt-dlp` (`backend/tests/fakes/yt-dlp`) so no network or media
tooling is needed. Frontend tests run under jsdom with Testing Library (`cd frontend &&
npm test`, or `npm run test:watch`). Run the app against a scratch data dir with:

```bash
VID_DWN_DATA_DIR=/tmp/vid-dwn \
VID_DWN_ALLOWED_MEDIA_ROOTS="$HOME/Videos:$HOME/Music" \
make run ARGS="--no-browser"
```

---

<div align="center">

<sub>Built for the machine it runs on.</sub>

</div>
