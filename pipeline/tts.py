import edge_tts
import asyncio
from pathlib import Path
from pydub import AudioSegment

VOICE_MAP = {
    "en": "en-US-AriaNeural",
    "es": "es-ES-ElviraNeural",
    "fr": "fr-FR-DeniseNeural",
    "de": "de-DE-KatjaNeural",
    "ja": "ja-JP-NanamiNeural",
    "ko": "ko-KR-SunHiNeural",
    "zh": "zh-CN-XiaoxiaoNeural",
    "ar": "ar-SA-ZariyahNeural",
    "hi": "hi-IN-SwaraNeural",
    "ta": "ta-IN-PallaviNeural",
    "pt": "pt-BR-FranciscaNeural",
    "it": "it-IT-ElsaNeural",
    "ru": "ru-RU-DariyaNeural"
}

async def generate(text, voice, path):
    communicate = edge_tts.Communicate(text=text, voice=voice)
    await communicate.save(path)

def synthesize_chunks(chunks, output_dir: Path, target_lang):
    output_dir.mkdir(parents=True, exist_ok=True)
    voice = VOICE_MAP.get(target_lang, "en-US-AriaNeural")

    for chunk in chunks:
        text = chunk.get("translated_text", "").strip()

        mp3_path = output_dir / f"{chunk['index']}.mp3"
        wav_path = output_dir / f"{chunk['index']}.wav"

        # 🔥 Handle empty text
        if not text:
            duration = chunk["end"] - chunk["start"]
            silence = AudioSegment.silent(duration=int(duration * 1000))
            silence.export(wav_path, format="wav")

            chunk["tts_path"] = str(wav_path)
            chunk["tts_duration"] = duration
            continue

        try:
            # Generate TTS
            asyncio.run(generate(text, voice, str(mp3_path)))

            # Convert MP3 → WAV
            audio = AudioSegment.from_mp3(mp3_path)
            audio.export(wav_path, format="wav")

            chunk["tts_path"] = str(wav_path)
            chunk["tts_duration"] = len(audio) / 1000.0

        except Exception as e:
            print(f"❌ TTS failed for chunk {chunk['index']}: {e}")

            # 🔥 Fallback: create silence
            duration = chunk["end"] - chunk["start"]
            silence = AudioSegment.silent(duration=int(duration * 1000))
            silence.export(wav_path, format="wav")

            chunk["tts_path"] = str(wav_path)
            chunk["tts_duration"] = duration

    return chunks