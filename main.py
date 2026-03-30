"""
VoxShift Backend — AI Video Dubbing Pipeline
============================================
Stack:
  - FastAPI           → REST API + WebSocket for progress
  - Whisper (OpenAI)  → Transcription + language detection (word-level timestamps)
  - GPT-4o            → Translation preserving tone/emotion
  - ElevenLabs        → Expressive multilingual TTS
  - FFmpeg            → Audio tempo-match, silence padding, final merge

Run:
  pip install -r requirements.txt
  uvicorn main:app --reload --port 8000
"""
import sys
sys.stdout.reconfigure(encoding='utf-8')
sys.stderr.reconfigure(encoding='utf-8')
from dotenv import load_dotenv
import os

load_dotenv()
import os, uuid, json, asyncio, tempfile, shutil
from pathlib import Path
from fastapi import FastAPI, UploadFile, File, Form, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, StreamingResponse
from contextlib import asynccontextmanager

from pipeline.extract_audio   import extract_audio
from pipeline.transcribe      import transcribe_and_detect
from pipeline.translate        import translate_script
from pipeline.tts              import synthesize_chunks
from pipeline.tempo_match      import tempo_match_chunks
from pipeline.merge            import merge_audio_video

# ── Directory setup ──────────────────────────────────────────────
UPLOAD_DIR = Path("uploads")
OUTPUT_DIR = Path("outputs")
UPLOAD_DIR.mkdir(exist_ok=True)
OUTPUT_DIR.mkdir(exist_ok=True)

# ── In-memory job store (use Redis in production) ────────────────
jobs: dict[str, dict] = {}

@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    # Cleanup temp files on shutdown
    for d in [UPLOAD_DIR, OUTPUT_DIR]:
        for f in d.glob("*"):
            try: f.unlink()
            except: pass

app = FastAPI(title="VoxShift API", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],        # restrict in production
    allow_methods=["*"],
    allow_headers=["*"],
)

# ────────────────────────────────────────────────────────────────
# POST /dub  — Upload video + kick off job
# ────────────────────────────────────────────────────────────────
@app.post("/dub")
async def start_dub(
    video: UploadFile = File(...),
    target_lang: str  = Form(...),
):
    job_id = str(uuid.uuid4())
    job_dir = UPLOAD_DIR / job_id
    job_dir.mkdir()

    # Save uploaded video
    video_path = job_dir / video.filename
    with open(video_path, "wb") as f:
        shutil.copyfileobj(video.file, f)

    jobs[job_id] = {
        "status": "queued",
        "step": None,
        "progress": 0,
        "target_lang": target_lang,
        "video_path": str(video_path),
        "output_path": None,
        "srt_path": None,
        "error": None,
        "meta": {},
    }

    # Run pipeline in background
    asyncio.create_task(run_pipeline(job_id))
    return {"job_id": job_id}


# ────────────────────────────────────────────────────────────────
# GET /status/{job_id}  — Poll job status
# ────────────────────────────────────────────────────────────────
@app.get("/status/{job_id}")
def get_status(job_id: str):
    job = jobs.get(job_id)
    if not job:
        raise HTTPException(404, "Job not found")
    return {
        "status":   job["status"],
        "step":     job["step"],
        "progress": job["progress"],
        "meta":     job["meta"],
        "error":    job["error"],
    }


# ────────────────────────────────────────────────────────────────
# WS /ws/{job_id}  — Real-time progress stream
# ────────────────────────────────────────────────────────────────
@app.websocket("/ws/{job_id}")
async def websocket_progress(ws: WebSocket, job_id: str):
    await ws.accept()
    try:
        last_progress = -1
        while True:
            job = jobs.get(job_id)
            if not job:
                await ws.send_json({"error": "Job not found"})
                break
            if job["progress"] != last_progress:
                last_progress = job["progress"]
                await ws.send_json({
                    "step":     job["step"],
                    "progress": job["progress"],
                    "status":   job["status"],
                    "meta":     job["meta"],
                    "error":    job["error"],
                })
            if job["status"] in ("done", "error"):
                break
            await asyncio.sleep(0.5)
    except WebSocketDisconnect:
        pass


# ────────────────────────────────────────────────────────────────
# GET /download/{job_id}  — Download dubbed video
# ────────────────────────────────────────────────────────────────
@app.get("/download/{job_id}")
def download_video(job_id: str):
    job = jobs.get(job_id)
    if not job or job["status"] != "done":
        raise HTTPException(404, "Output not ready")
    
    # Use unique filename with job_id to prevent caching issues
    unique_filename = f"dubbed_{job_id}.mp4"
    
    response = FileResponse(
        job["output_path"],
        media_type="video/mp4",
        filename=unique_filename,
    )
    # Prevent browser caching
    response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    response.headers["Pragma"] = "no-cache"
    response.headers["Expires"] = "0"
    return response


@app.get("/download/{job_id}/srt")
def download_srt(job_id: str):
    job = jobs.get(job_id)
    if not job or not job.get("srt_path"):
        raise HTTPException(404, "SRT not ready")
    
    # Use unique filename with job_id to prevent caching issues
    unique_filename = f"subtitles_{job_id}.srt"
    
    response = FileResponse(
        job["srt_path"],
        media_type="text/plain",
        filename=unique_filename,
    )
    # Prevent browser caching
    response.headers["Cache-Control"] = "no-store, no-cache, must-revalidate, max-age=0"
    response.headers["Pragma"] = "no-cache"
    response.headers["Expires"] = "0"
    return response


# ────────────────────────────────────────────────────────────────
# Pipeline orchestrator
# ────────────────────────────────────────────────────────────────
async def run_pipeline(job_id: str):
    job = jobs[job_id]
    video_path   = Path(job["video_path"])
    target_lang  = job["target_lang"]
    job_dir      = video_path.parent
    output_path  = OUTPUT_DIR / f"{job_id}_dubbed.mp4"
    srt_path     = OUTPUT_DIR / f"{job_id}_subtitles.srt"

    def update(step: str, progress: int, **meta_updates):
        job["step"]     = step
        job["progress"] = progress
        job["status"]   = "processing"
        job["meta"].update(meta_updates)

    try:
        # ── Step 1: Extract audio ──────────────────────────────
        update("extract_audio", 5)
        audio_path = await asyncio.to_thread(
            extract_audio, video_path, job_dir / "audio.wav"
        )
        update("extract_audio", 12)

        # ── Step 2: Transcribe + detect language ───────────────
        update("transcribe", 15)
        transcript = await asyncio.to_thread(
            transcribe_and_detect, audio_path
        )
        update("transcribe", 35,
               detected_lang=transcript["language"],
               chunk_count=len(transcript["chunks"]))

        # ── Step 3: Translate ──────────────────────────────────
        update("translate", 38)
        translated = await asyncio.to_thread(
            translate_script, transcript["chunks"], target_lang
        )
        # Write SRT
        write_srt(translated, srt_path)
        update("translate", 55, srt_ready=True)

        # ── Step 4: TTS — expressive voice per chunk ──────────
        update("tts", 58)
        tts_chunks = await asyncio.to_thread(
            synthesize_chunks, translated, job_dir / "tts_chunks", target_lang
        )
        update("tts", 75)

        # ── Step 5: Tempo-match chunks ─────────────────────────
        update("tempo_match", 77)
        matched_chunks = await asyncio.to_thread(
            tempo_match_chunks, tts_chunks, job_dir / "matched_chunks"
        )
        update("tempo_match", 88)

        # ── Step 6: Merge ──────────────────────────────────────
        update("merge", 90)
        await asyncio.to_thread(
            merge_audio_video, video_path, matched_chunks, output_path
        )
        update("merge", 100)

        job["status"]      = "done"
        job["output_path"] = str(output_path)
        job["srt_path"]    = str(srt_path)
        job["meta"]["output_file"] = output_path.name

    except Exception as e:
        job["status"] = "error"
        job["error"]  = str(e)
        raise


# ────────────────────────────────────────────────────────────────
# SRT writer
# ────────────────────────────────────────────────────────────────
def write_srt(chunks: list[dict], path: Path):
    """Write translated chunks to .srt subtitle file."""
    lines = []
    for i, chunk in enumerate(chunks, 1):
        start = seconds_to_srt_time(chunk["start"])
        end   = seconds_to_srt_time(chunk["end"])
        lines.append(f"{i}\n{start} --> {end}\n{chunk['translated_text']}\n")
    path.write_text("\n".join(lines), encoding="utf-8")


def seconds_to_srt_time(s: float) -> str:
    h  = int(s // 3600)
    m  = int((s % 3600) // 60)
    sec = int(s % 60)
    ms  = int((s - int(s)) * 1000)
    return f"{h:02}:{m:02}:{sec:02},{ms:03}"
