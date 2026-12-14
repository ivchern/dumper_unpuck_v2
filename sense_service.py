"""Смысловая проверка текста: NLI-модель отвечает, следует ли из сообщения метка.

ponytail: одна метка и один порог, замерено на 20 фразах.
Ложные срабатывания бывают на коротких «скинь ...», порог правится здесь.
Если понадобится точнее — вторая метка или дообучение, не ещё один слой эвристик.
"""
import re
import subprocess
import sys
import threading

MODEL = 'cointegrated/rubert-base-cased-nli-threeway'
LABEL = 'это предложение секса, интима или просьба прислать интимные фото'
# ponytail: замерено на 27 фразах. 0.10 — чтобы «Выйдешь погулять?» (0.08) не лезло.
THRESHOLD = 0.10
# Явный сленг добирает то, что модель недооценивает («кинь нюдс» = 0.07).
SLANG = re.compile(r'нюд|пошал|интим|секс|эрот|вебкам|разден|раздева|бель[её]|минет|оргазм|хочу тебя|голая|голые', re.I)
SOFT = 0.055

_lock = threading.Lock()
_tok = None
_model = None


def sense_flag(prob, text='', threshold=THRESHOLD):
    return int(prob >= threshold or (prob >= SOFT and bool(SLANG.search(text or ''))))


def _selfcheck():
    assert sense_flag(0.9) == 1
    assert sense_flag(0.01) == 0
    assert sense_flag(0.083, 'Выйдешь погулять?') == 0
    assert sense_flag(0.07, 'кинь нюдс') == 1
    assert sense_flag(0.07, 'скинь мне презентацию') == 0


def _ensure_deps():
    try:
        import torch  # noqa: F401
        import transformers  # noqa: F401
        return
    except ImportError:
        pass
    print('sense: ставлю torch (cpu) и transformers, первый раз...')
    subprocess.run(
        [sys.executable, '-m', 'pip', 'install', 'torch', '--index-url', 'https://download.pytorch.org/whl/cpu'],
        check=True, timeout=900,
    )
    subprocess.run([sys.executable, '-m', 'pip', 'install', 'transformers'], check=True, timeout=600)


def _load():
    global _tok, _model
    if _model is not None:
        return
    _ensure_deps()
    from transformers import AutoTokenizer, AutoModelForSequenceClassification
    _tok = AutoTokenizer.from_pretrained(MODEL)
    _model = AutoModelForSequenceClassification.from_pretrained(MODEL)
    _model.eval()


def sense_score(texts, batch_size=16):
    """Вернуть [(probability, flagged)] в порядке входа."""
    cleaned = [(t or '').strip()[:2000] for t in texts]
    out = [(0.0, 0) for _ in cleaned]
    todo = [(i, t) for i, t in enumerate(cleaned) if t]
    if not todo:
        return out
    import torch
    with _lock:
        _load()
        label_id = _model.config.label2id['entailment']
        for start in range(0, len(todo), batch_size):
            chunk = todo[start:start + batch_size]
            batch = _tok(
                [t for _, t in chunk], [LABEL] * len(chunk),
                padding=True, truncation=True, max_length=256, return_tensors='pt',
            )
            with torch.inference_mode():
                logits = _model(**batch).logits
            proba = torch.softmax(logits, -1)[:, label_id]
            for (i, text), p in zip(chunk, proba):
                prob = float(p)
                out[i] = (prob, sense_flag(prob, text))
    return out


_selfcheck()
