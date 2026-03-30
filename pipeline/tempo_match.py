import subprocess
from pathlib import Path

def tempo_match_chunks(chunks, output_dir: Path):
    output_dir.mkdir(parents=True, exist_ok=True)

    for chunk in chunks:
        input_file = chunk["tts_path"]
        output_file = output_dir / f"{chunk['index']}.wav"

        original = chunk["duration"]
        generated = chunk["tts_duration"]

        if generated == 0:
            continue

        ratio = generated / original

        # 🔥 Build valid atempo chain
        filters = []

        if ratio > 1:
            speed = ratio
            while speed > 2.0:
                filters.append("atempo=2.0")
                speed /= 2.0
            filters.append(f"atempo={speed}")

        else:
            speed = ratio
            while speed < 0.5:
                filters.append("atempo=0.5")
                speed /= 0.5
            filters.append(f"atempo={speed}")

        subprocess.run([
            "ffmpeg", "-y",
            "-i", str(input_file),
            "-filter:a", ",".join(filters),
            str(output_file)
        ])

        chunk["matched_path"] = str(output_file)

    return chunks