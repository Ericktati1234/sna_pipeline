from kafka import KafkaConsumer
import json
from pymongo import MongoClient
from gensim.utils import simple_preprocess
from gensim.corpora import Dictionary
from gensim.models.ldamodel import LdaModel
import numpy as np
import time

# --- Conexión a MongoDB ---
mongo = MongoClient('mongodb://localhost:27017/')
db = mongo['sna_db']
col = db['reddit_topics']

# --- Consumidor de Kafka ---
consumer = KafkaConsumer(
    'reddit_posts',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    enable_auto_commit=True,
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

# --- Limpieza para MongoDB ---
def clean_for_mongo(data):
    if isinstance(data, dict):
        return {k: clean_for_mongo(v) for k, v in data.items()}
    elif isinstance(data, list):
        return [clean_for_mongo(v) for v in data]
    elif isinstance(data, (np.float32, np.float64)):
        return float(data)
    elif isinstance(data, (np.int32, np.int64)):
        return int(data)
    else:
        return data

print("🟢 Esperando mensajes de Kafka...")

texts = []
metas = []

while True:
    msgs = consumer.poll(timeout_ms=5000)
    new_msgs = 0

    for tp, records in msgs.items():
        for msg in records:
            post = msg.value
            print(f"Recibido: {post['title']}")
            tokens = simple_preprocess(post['text'])
            texts.append(tokens)
            metas.append({
                'id': post['id'],
                'title': post['title'],
                'text': post['text'],
                'score': post['score'],
                'subreddit': post['subreddit']
            })
            new_msgs += 1

    if new_msgs > 0:
        dictionary = Dictionary(texts)
        corpus = [dictionary.doc2bow(t) for t in texts]
        lda = LdaModel(corpus=corpus, id2word=dictionary, num_topics=3, passes=5)

        for meta, bow in zip(metas, corpus):
            topic_probs = lda.get_document_topics(bow)
            topic_probs = [(int(topic_id), float(prob)) for topic_id, prob in topic_probs]
            meta['topics'] = topic_probs
            col.insert_one(clean_for_mongo(meta))
            print(f"Guardado en MongoDB: {meta['title']}")

        texts.clear()
        metas.clear()
    else:
        print("⏸️ Sin mensajes nuevos, esperando 10 segundos...")

    time.sleep(10)
