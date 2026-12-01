# Deploying RaftKV Demo

RaftKV includes a single-container demo deployment (`demo_main.py` + `raftkv/gateway.py`) that runs all 3 Raft nodes internally on `127.0.0.1:8001..8003` behind an `aiohttp` reverse proxy on `$PORT` (default `8080`), with `DEMO_MODE=1` safeguards enabled.

> **Note:** Free tiers on Render and Hugging Face Spaces automatically sleep after inactivity. On wake-up, the container restarts with a fresh wiped data directory (~5–15s cold start).
>
> **Memory Footprint:** Measured locally on Windows 11 (`Python 3.14.5`) running `demo_main.py` (`DEMO_MODE=1`, 3 Raft nodes + gateway + launcher) under 2 minutes of chaos autopilot workload (writes every 1.4s + random crashes/recovers): **peak total RSS = 200.4 MB** (fits comfortably within Render's 512 MB free tier).

## Option 1: Render (Web Service via Docker)
1. Push your repository to GitHub (already at `https://github.com/SagarSharmaH/Rftkv`).
2. In the Render Dashboard, click **New +** → **Web Service** and connect your GitHub repository.
3. Choose **Docker** as the Runtime (Render will automatically detect `Dockerfile`).
4. Set **Health Check Path** to `/healthz`.
5. Optionally set environment variables:
   - `DEMO_MODE=1` (enabled by default in `Dockerfile`)
   - `DEMO_RESET_HOURS=4` (interval for periodic data resets)
6. Click **Create Web Service**. Render injects `$PORT` automatically and routes HTTPS traffic to the gateway.

## Option 2: Hugging Face Spaces (Docker)
1. Go to [huggingface.co/new-space](https://huggingface.co/new-space).
2. Enter a Space name, select **Docker** as the Space SDK, and choose **Blank**.
3. Push the repository (or link GitHub) to your Space's git remote.
4. Add a `README.md` YAML frontmatter block at the top of the Space's `README.md` with `app_port: 7860` (or set `PORT=7860` in Space Settings → Variables), since Hugging Face Spaces expects port `7860` by default unless `app_port: 8080` is specified:
   ```yaml
   ---
   title: RaftKV Demo
   sdk: docker
   app_port: 8080
   ---
   ```
5. Once built, the live interactive dashboard is available at your Space URL.
