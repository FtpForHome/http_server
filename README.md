# HTTP Server

Android media receiver that serves the selected device folder over authenticated HTTP. The native foreground service owns the listener so streaming and download jobs continue while the app is in the background.

## Features

- Streams files and supports HTTP byte ranges (`Range` / `206 Partial Content`) for video seeking.
- Advertises a UPnP/DLNA MediaServer over SSDP so VLC and compatible TVs can discover and browse media.
- Lists folders as browsable HTML for a browser and as JSON through `/files/...` requests.
- Accepts file uploads, directory creation, rename, and delete requests.
- Accepts authenticated download jobs and downloads HTTP(S) links in the background with progress and result records.
- Exposes battery/server status and diagnostics in the app.
- Binds to port `8080`, falling back to `8081`; access is restricted to private IPv4 LAN addresses and protected by HTTP Basic credentials.

The app displays its address, port, manager username, and six digit manager PIN on the receiver screen. VLC can find the server under **Local Network** while it is running. Media browsing and streaming under `/files/` are passwordless for TVs and players; status and management endpoints still require the manager PIN. HTTP is unencrypted, so use it on a trusted network.

## Manager API

Media `GET` and `HEAD` requests to `/`, `/files`, and `/files/...` are passwordless. All status and management requests require `Authorization: Basic ...` using username `http` and the displayed manager PIN.

| Request | Purpose |
| --- | --- |
| `GET /api/status` | Server and battery status JSON |
| `GET /api/jobs/{id}` | Download job result JSON |
| `GET /files/{path}` | Folder listing or file contents; supports byte ranges |
| `PUT /files/{path}` | Upload a file (optional `?append=true`) |
| `DELETE /files/{path}` | Delete a file or folder |
| `POST /api/mkdir` | Create folder with JSON `{ "path": "folder" }` |
| `POST /api/rename` | Rename/move with JSON `{ "source": "old", "destination": "new" }` |
| `POST /api/jobs` | Submit JSON `{ "id": "job_1", "url": "https://example.test/video.mp4", "fileName": "video.mp4" }` |

The equivalent legacy control paths `/.receiver/status.json`, `/.receiver/jobs/{id}.json`, and `/.receiver/results/{id}.json` are supported for migration from FTP clients.

## Android download storage plugin

`plugins/download_storage` uses Android's Storage Access Framework for the shared download folder. Select the destination in the app before starting downloads. Job and result metadata is kept in app-private storage.

## Diagnostics

Open the receipt icon in the app bar to view or copy persistent logs, including server lifecycle, download progress/failures, storage errors, and Android process-exit details when available.
