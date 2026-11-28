# dotFlow

dotFlow — scheduler berbasis .NET yang **dinamis**: tambah/edit/hapus job lewat Web UI atau API tanpa restart. Job berupa aplikasi console .NET (atau executable lain) yang di-upload sebagai **zip artifact**, dijadwalkan dengan **cron expression** (6 field, dengan detik), dan output-nya bisa di-**stream real-time**.

## Fitur

- ✅ CRUD job via REST API + Razor Pages UI
- ✅ **Swagger UI + OpenAPI 3.0** di `/swagger` — dokumentasi API lengkap untuk integrasi
- ✅ Upload artifact zip (hasil `dotnet publish`), entry file `.dll` (cross-platform via `dotnet`) atau native binary
- ✅ Cron expression dinamis — diedit via API/UI langsung reschedule tanpa restart (pakai [Cronos](https://github.com/HangfireIO/Cronos))
- ✅ Run manual dengan **SSE streaming** output, atau `mode=async` (balikin `runId`, log bisa dibuka belakangan)
- ✅ Riwayat run (by cron & manual) + log per run, bisa di-tail
- ✅ **Serial per job, paralel antar job**: job yang sama gak bisa jalan dobel (manual atau cron, dua-duanya dijaga — manual ke-tolak `409 Conflict`, cron tick di-skip dengan warning), job berbeda tetap jalan paralel
- ✅ Argument per job (command-line style, dukung quoted args) + environment variables (JSON)
- ✅ Timeout per job (proses dibunuh → status `Timeout`)
- ✅ Cancel run yang lagi jalan
- ✅ **Remote execution (daemon/worker)**: register daemon di server lain, job bisa di-target ke daemon tertentu — proses jalan di server daemon, log & status tetap live di orchestrator. Daemon stateless (tanpa DB), auth token (hash SHA256), status online/offline monitoring
- ✅ SQLite + EF Core (WAL mode), migrasi otomatis saat startup

## Struktur

```
src/
  DotFlow.Web/    # ASP.NET Core: API + Razor Pages UI
  DotFlow.Core/   # Engine inti (scheduling, process runner, SSE registry), daemon registry
  DotFlow.Data/   # EF Core + SQLite
samples/
  SampleJob/        # Contoh job console app buat di-upload
data/
  scheduler.db      # SQLite
  artifacts/{id}/   # zip yang di-extract per job
  logs/{runId}.log  # output per run
```

## Konfigurasi database

Demo jalan dengan SQLite out-of-the-box. Migrasi ke prod database tinggal ganti config (appsettings.json atau environment variable):

| Provider | Config |
|---|---|
| SQLite (default) | `Database:Provider=Sqlite`, `Database:Connection=data/scheduler.db` (atau connection string lengkap) |
| PostgreSQL | `Database:Provider=Postgres`, `Database:Connection=Host=localhost;Database=scheduler;Username=…;Password=…` |
| SQL Server | `Database:Provider=SqlServer`, `Database:Connection=Server=…;Database=scheduler;…` |

Environment variable equivalents: `SCHEDULER_DB_PROVIDER`, `SCHEDULER_DB_CONNECTION`.

```json
// appsettings.Production.json
{
  "Database": {
    "Provider": "Postgres",
    "Connection": "Host=db;Database=scheduler;Username=scheduler;Password=…"
  }
}
```

Migrations untuk provider lain di-generate dengan env var, contoh Postgres:

```bash
SCHEDULER_DB_PROVIDER=Postgres \
SCHEDULER_DB_CONNECTION="Host=localhost;Database=scheduler;Username=postgres;Password=postgres" \
dotnet ef migrations add InitialPostgres --project src/DotFlow.Data --startup-project src/DotFlow.Web
```

(Migrations apply otomatis saat startup, jadi begitu schema-nya di-generate per provider, deploy tinggal jalan. Database SQLite dan folder `data/` dibuat otomatis saat pertama kali jalan — gak perlu setup apa pun.)

## Menjalankan

```bash
dotnet run --project src/DotFlow.Web --urls http://localhost:5099
```

Buka `http://localhost:5099` — dashboard job.

## Membuat & Meng-upload Job (contoh dengan SampleJob)

```bash
# 1. Publish + zip
dotnet publish samples/SampleJob -c Release -o /tmp/samplejob-publish
cd /tmp/samplejob-publish && zip -q -r /tmp/SampleJob.zip .

# 2. Buat job via API
curl -X POST http://localhost:5099/api/jobs \
  -F "name=Sample Job" \
  -F "cron=*/30 * * * * *" \
  -F "arguments=--duration=5 --interval=1 --tag=hello" \
  -F "entryType=DotnetDll" \
  -F "entryFile=SampleJob.dll" \
  -F "artifact=@/tmp/SampleJob.zip"
```

Atau lewat UI: **+ New Job** → isi form + upload zip.

> **Catatan entry file**: pilih `DotnetDll` + file `.dll` untuk cross-platform (dijalankan `dotnet SampleJob.dll`), atau `JavaJar` + file `.jar` untuk job Java (dijalankan `java -jar`, butuh `JAVA_HOME`/`java` di PATH). `NativeExecutable` hanya jalan jika binary cocok dengan OS host.

## API

**📖 Swagger UI tersedia di [`/swagger`](http://localhost:5099/swagger)** — dokumen OpenAPI 3.0 di `/openapi/v1.json`.
Kalau mau integrasi, jadikan Swagger UI sebagai acuan utama: tiap endpoint ada summary, deskripsi field multipart, contoh event SSE, dan kemungkinan response (200/202/400/404/409).

| Method | Route | Keterangan |
|---|---|---|
| GET | `/api/jobs` | Daftar job |
| GET | `/api/jobs/{id}` | Detail job |
| POST | `/api/jobs` | Buat job (multipart: metadata + `artifact` zip) |
| PUT | `/api/jobs/{id}` | Edit (cron/args/enabled/dll) — auto reschedule |
| DELETE | `/api/jobs/{id}` | Hapus job + artifact |
| POST | `/api/jobs/{id}/enable` · `/disable` | Toggle schedule |
| GET | `/api/jobs/{id}/next-occurrences?count=3` | Preview jadwal berikutnya |
| POST | `/api/jobs/{id}/run` | **Run manual** — `mode=stream` (default, SSE) atau `mode=async` (→ `runId`) |
| GET | `/api/jobs/{id}/runs?limit=50` | Riwayat run |
| GET | `/api/runs/{runId}` | Detail run |
| POST | `/api/runs/{runId}/cancel` | Cancel run (kill proses) |
| GET | `/api/runs/{runId}/logs` | Log run — SSE live kalau masih running, plain text kalau selesai (`?tail=100`) |

### Contoh run manual + streaming

```bash
# Streaming langsung di terminal (Ctrl+C aman, proses tetap jalan)
curl -N -X POST http://localhost:5099/api/jobs/{id}/run

# Async: ambil runId, lihat log belakangan
RUN=$(curl -s -X POST "http://localhost:5099/api/jobs/{id}/run?mode=async" | jq -r .runId)
curl -N http://localhost:5099/api/runs/$RUN/logs   # live SSE
curl http://localhost:5099/api/runs/$RUN/logs      # snapshot setelah selesai
```

### Contoh edit cron dinamis

```bash
curl -X PUT http://localhost:5099/api/jobs/{id} -F "cron=0 */5 * * * *" -F "arguments=--tag=baru"
```

## Cron format

6 field (detik pertama), standar cron:

```
┌───────────── detik (0–59)
│ ┌────────────── menit (0–59)
│ │ ┌─────────────── jam (0–23)
│ │ │ ┌──────────────── hari bulan (1–31)
│ │ │ │ ┌───────────────── bulan (1–12)
│ │ │ │ │ ┌────────────────── hari minggu (0–6)
* * * * * *
```

Contoh: `*/10 * * * * *` (tiap 10 detik) · `0 */5 * * * *` (tiap 5 menit) · `0 0 12 * * *` (tiap hari jam 12:00)

### Penjelasan cron dalam bahasa manusia

Setiap job menampilkan **deskripsi cron** di API & UI, plus live preview saat create/edit form:

| Expression | Deskripsi |
|---|---|
| `*/15 * * * * *` | Every 15 seconds |
| `0 */5 * * * *` | Every 5 minutes |
| `0 0 * * * *` | Every hour at minute 0 |
| `0 0 9,18 * * *` | Every day at 09:00, 18:00 |
| `0 0 9 * * 1-5` | At 09:00 on weekdays (Mon–Fri) |
| `0 30 12 1 * *` | On day 1 of every month at 12:30 |
| `0 0 0 * * 0` | At 00:00 every Sunday |
| `* * * * * *` | Every second |

Endpoint: `GET /api/cron/describe?expression=0 0 9 * * 1-5` (invalid cron → 400 dengan pesan error).

## Overlap protection

1 job = maksimal 1 run aktif, apapun trigger-nya:

- Manual run saat cron run jalan → **409 Conflict** (berisi info run aktif)
- Cron tick saat run sebelumnya masih jalan → **tick di-skip** (tidak di-antrekan), dicatat di log scheduler
- Job **berbeda** tidak saling memblokir — semuanya jalan paralel

## SampleJob arguments

| Argumen | Efek |
|---|---|
| `--duration=NN` | Durasi total (detik, default 10) |
| `--interval=NN` | Interval heartbeat (detik, default 1) |
| `--tag=XYZ` | Nilai yang di-echo di tiap heartbeat |
| `--env=NAME` | Pilih environment (Development/Staging/Production) — menang over env var |
| `--connection-string=CS` | Override connection string (demo pola config-over-argument) |
| `--fail` | Exit code 1 di akhir (test status Failed) |
| `--exit=NN` | Custom exit code |
| `--crash` | Unhandled exception di tengah jalan |

## Demo env var & config per environment

SampleJob dateng dengan 3 file config (`appsettings.json`, `appsettings.Development.json`,
`appsettings.Staging.json`) yang ikut ke-zip bareng artifact. Precedence config-nya
(tinggi ke rendah):

1. **Argumen** `--connection-string=...` — config-over-argument
2. **Environment variables** dari field *Environment Variables* per job (JSON di UI/API) —
   .NET convention pakai `__`: `ConnectionStrings__Default` menimpa `ConnectionStrings:Default`
3. **`appsettings.{ENV}.json`** — file per environment, dipilih lewat env `DOTNET_ENVIRONMENT`
   (atau argumen `--env=NAME`, atau default `Production`)
4. **`appsettings.json`** — baked-in

Contoh: bikin job dengan Environment Variables:

```json
{
  "DOTNET_ENVIRONMENT": "Staging",
  "ConnectionStrings__Default": "Server=B; Database=ProdDb; User Id=svc; Password=...;"
}
```

Log run-nya nanti nunjukin: `appsettings.Staging.json` kebaca (`ApiKey=staging-key-xyz`) dan
connection string dari env var menang (`Server=B`), plus `TZ`/`SCHEDULER_*` yang di-inject
scheduler. Password otomatis ke-mask (`Password=***`) di log.

## Remote execution (Daemon/Worker)

Job gak harus jalan di server orchestrator. Lo bisa register **daemon** (worker) di server lain —
proses job dieksekusi di sana, tapi job, cron, log, dan riwayat run tetap dikelola orchestrator.

```
┌─────────────────────────┐          ┌──────────────────────────┐
│ SERVER A (Orchestrator)  │          │ SERVER B (Daemon/Worker) │
│  UI + API + cron + DB    │ ◄──────── │  DotFlow.Daemon        │
│  satu sumber kebenaran   │ ────────► │  eksekusi proses lokal   │
└─────────────────────────┘          └──────────────────────────┘
   komando via long-poll (daemon pull) + artifact/log via HTTP
```

### Setup

1. **Register daemon** (di UI halaman *Daemons* atau API):

   ```
   POST /api/daemons  {"name": "server-b"}
   → { "id": "...", "token": "<SEKALI LIAT DOANG>" }
   ```

   Token disimpen sebagai **SHA-256 hash** di DB — token asli cuma muncul sekali di respons register.

2. **Start daemon di server B**:

   ```
   dotnet DotFlow.Daemon.dll --orchestrator=http://server-a:5099 --token=<token> --name=server-b
   ```

   Daemon tanpa DB (stateless), cuma butuh akses **outbound** ke orchestrator (aman di belakang NAT).
   Dia long-poll komando tiap saat, download artifact pas ada run, stream log balik, lapor exit code.

3. **Target job ke daemon**: pas create/edit job, isi field `targetDaemon` (GUID daemon) —
   via UI (dropdown *Run On*) atau multipart API. Kosong/`local` = jalan di orchestrator (default).

### Cara kerja

- **Komando**: orchestrator enqueue ke antrean in-memory per daemon; daemon ambil via long-poll
  (`POST /api/daemon/heartbeat`, nunggu ≤ 25s). Heartbeat sekalian jadi sinyal hidup.
- **Artifact**: daemon `GET /api/daemon/artifact/{jobId}` (zip di-buat on-the-fly dari folder artifact).
- **Log**: daemon batch kirim baris stdout/stderr (`POST /api/daemon/logs`) → orchestrator append
  ke file log + relay ke subscriber SSE — **log viewer tetap live seperti biasa**.
- **Hasil**: daemon lapor `POST /api/daemon/run-complete` (exit code/status) → orchestrator finalize run.
- **Cancel**: dari UI/API → orchestrator enqueue komando cancel → daemon kill process tree → lapor.
- **Daemon offline**: job yang di-trigger pas daemon-nya mati langsung gagal dengan pesan jelas
  (`Daemon 'x' offline (last seen Ns lalu)`), bukan nyangkut Pending.
- **Monitoring**: halaman *Daemons* nampilin status online/offline (heartbeat < 30s), last seen,
  jumlah job yang target dia. Auto-refresh tiap 10 detik.
- **Delete daemon**: token-nya langsung invalid; job yang target dia fallback jalan lokal.

### Endpoint daemon (auth via header `X-Daemon-Token`)

| Endpoint | Fungsi |
|---|---|
| `POST /api/daemon/heartbeat` | Long-poll komando (≤25s) + sinyal hidup |
| `GET /api/daemon/artifact/{jobId}` | Download artifact zip job |
| `POST /api/daemon/logs` | Upload batch log lines |
| `POST /api/daemon/run-complete` | Lapor run selesai (exit code/status) |
