from deep_translator import GoogleTranslator

def translate_script(chunks, target_lang):
    for chunk in chunks:
        try:
            chunk["translated_text"] = GoogleTranslator(
                source="auto",
                target=target_lang
            ).translate(chunk["text"])
        except:
            chunk["translated_text"] = chunk["text"]

    return chunks