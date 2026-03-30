import subprocess
from pathlib import Path

def extract_audio(video_path: Path, output_path: Path) -> Path:
    subprocess.run([
        "ffmpeg", "-y",
        "-i", str(video_path),
        "-vn",
        "-acodec", "pcm_s16le",
        "-ar", "16000",
        "-ac", "1",
        str(output_path)
    ])
    return output_path