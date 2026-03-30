import whisper

model = whisper.load_model("base")

def transcribe_and_detect(audio_path):
    result = model.transcribe(str(audio_path))

    chunks = []
    for i, seg in enumerate(result["segments"]):
        start = seg["start"]
        end = seg["end"]

        chunks.append({
            "index": i,
            "start": start,
            "end": end,
            "duration": end - start,
            "text": seg["text"]
        })

    return {
        "language": result["language"],
        "chunks": chunks
    }