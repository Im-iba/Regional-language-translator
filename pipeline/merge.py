import subprocess
from pathlib import Path

def merge_audio_video(video_path: Path, chunks, output_path: Path):
    # Use job_id from output_path name to create unique temp files
    job_id = output_path.stem.replace("_dubbed", "")
    temp_dir = output_path.parent

    list_file = temp_dir / f"{job_id}_files.txt"
    final_audio = temp_dir / f"{job_id}_final.wav"

    with open(list_file, "w", encoding="utf-8") as f:
        count = 0

        for chunk in chunks:
            path = chunk.get("matched_path")

            if not path or not Path(path).exists():
                print("⚠ Skipping missing file:", path)
                continue

            # 🔥 FIX: absolute path
            path = str(Path(path).resolve()).replace("\\", "/")

            f.write(f"file '{path}'\n")
            count += 1

    if count == 0:
        raise Exception("❌ No audio chunks to merge")

    subprocess.run([
        "ffmpeg", "-y",
        "-f", "concat",
        "-safe", "0",
        "-i", str(list_file),
        "-ar", "16000",
        "-ac", "1",
        "-c:a", "pcm_s16le",
        str(final_audio)
    ])

    if not final_audio.exists():
        raise Exception("❌ final.wav not created")

    subprocess.run([
        "ffmpeg", "-y",
        "-i", str(video_path),
        "-i", str(final_audio),
        "-map", "0:v:0",
        "-map", "1:a:0",
        "-c:v", "copy",
        "-c:a", "aac",
        "-shortest",
        str(output_path)
    ])