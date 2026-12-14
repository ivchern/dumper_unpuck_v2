from natasha import (
    Segmenter, MorphVocab,
    NewsEmbedding, NewsMorphTagger, NewsSyntaxParser, NewsNERTagger,
    PER, NamesExtractor, Doc
)
from collections import Counter
import re

print("Загрузка моделей Natasha NLP...")
segmenter = Segmenter()
morph_vocab = MorphVocab()
emb = NewsEmbedding()
morph_tagger = NewsMorphTagger(emb)
ner_tagger = NewsNERTagger(emb)
names_extractor = NamesExtractor(morph_vocab)
print("Модели Natasha успешно загружены!")

STOP_WORDS = { 'это', 'как', 'так', 'что', 'для', 'если', 'все', 'при', 'на', 'же', 'то', 'да', 'из', 'за', 'или', 'по', 'об', 'вы', 'до', 'он', 'она', 'они', 'меня', 'тебя', 'тебе', 'мне', 'был', 'была', 'были', 'было', 'только', 'еще', 'уже', 'нет', 'будет', 'там', 'тут', 'где', 'потом', 'очень', 'просто', 'вам', 'вас', 'нас', 'нам', 'них', 'ним', 'кто', 'чей', 'какой', 'такой', 'этот', 'тот', 'может', 'быть', 'весь', 'свой', 'себя', 'чтобы', 'теперь', 'тоже', 'даже', 'чтоб', 'его', 'ее', 'под', 'весь', 'сам', 'привет', 'угу', 'ага', 'пока', 'окей', 'ок', 'ладный', 'хорошо', 'давай', 'зачем', 'почему', 'когда', 'мой', 'твой', 'наш', 'ваш', 'мочь', 'который', 'ли', 'лишь', 'спасибо', 'пожалуйста' }

STOP_PHRASES = { 'доброе утро', 'спокойной ночи', 'добрый вечер', 'добрый день', 'сладких снов' }

def get_natasha_themes(texts_list, mode='mixed', limit=250):
    if not texts_list:
        return []

    full_text = " . ".join([t for t in texts_list if isinstance(t, str)])
    
    try:
        doc = Doc(full_text)
        doc.segment(segmenter)
        doc.tag_morph(morph_tagger)
        doc.tag_ner(ner_tagger)
    except Exception as e:
        print("Ошибка обработки в Natasha:", e)
        return []

    word_counts = Counter()
    tokens = doc.tokens

    def lower_texts(*toks):
        return " ".join(t.text.lower() for t in toks)
    
    def is_not_stop(phrase):
        return set(phrase.split()).isdisjoint(STOP_WORDS)
        
    def is_valid(*toks):
        return all(len(t.text) > 2 and t.text.isalpha() for t in toks)

    # 1. ENTITIES (Сущности)
    if mode in ['mixed', 'entities']:
        for span in doc.spans:
            span.normalize(morph_vocab)
            if span.normal:
                term = span.normal.lower()
                if term not in STOP_WORDS and term not in STOP_PHRASES and len(term) > 2:
                    weight = 5 if mode == 'mixed' else 1
                    word_counts[term] += weight

    # 2. PHRASES (Словосочетания 2-3 слова)
    if mode in ['mixed', 'phrases']:
        # Биграммы (ADJ+NOUN, NOUN+NOUN, VERB+NOUN)
        for i in range(len(tokens) - 1):
            t1 = tokens[i]
            t2 = tokens[i+1]
            if is_valid(t1, t2):
                phrase = lower_texts(t1, t2)
                if phrase not in STOP_PHRASES and is_not_stop(phrase):
                    if t1.pos in ['ADJ', 'NOUN', 'VERB'] and t2.pos == 'NOUN':
                        weight = 3 if mode == 'mixed' else 1
                        word_counts[phrase] += weight
                        
        # Триграммы (NOUN + PREP + NOUN) например: "ключи от машины"
        for i in range(len(tokens) - 2):
            t1, t2, t3 = tokens[i], tokens[i+1], tokens[i+2]
            if is_valid(t1, t3) and len(t2.text) <= 3 and t2.pos == 'ADP':
                if t1.pos == 'NOUN' and t3.pos == 'NOUN':
                    phrase = lower_texts(t1, t2, t3)
                    if phrase not in STOP_PHRASES and t1.text.lower() not in STOP_WORDS and t3.text.lower() not in STOP_WORDS:
                        weight = 4 if mode == 'mixed' else 1
                        word_counts[phrase] += weight

    # 3. NOUNS (Одиночные слова)
    if mode in ['mixed', 'nouns']:
        for token in tokens:
            token.lemmatize(morph_vocab)
            if token.pos in ['NOUN'] and token.lemma:
                lemma = token.lemma.lower()
                if len(lemma) > 2 and lemma not in STOP_WORDS:
                    weight = 1
                    word_counts[lemma] += weight

    print(f"Natasha [{mode}] found unique terms/phrases:", len(word_counts))
    top_words = [{'name': k, 'value': v} for k, v in word_counts.most_common(limit)]
    return top_words
