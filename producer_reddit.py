import json
import time
import random
from kafka import KafkaProducer
import praw
from prawcore.exceptions import RequestException, ResponseException, ServerError, Forbidden
from reddit_config import REDDIT

# --- Configuración de Reddit ---
reddit = praw.Reddit(
    client_id=REDDIT['client_id'],
    client_secret=REDDIT['client_secret'],
    user_agent=REDDIT['user_agent']
)

# --- Configuración de Kafka ---
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8'),
    retries=5
)

def produce_from_subreddit(subreddit_name='python', limit=10):
    subreddit = reddit.subreddit(subreddit_name)
    for post in subreddit.new(limit=limit):
        data = {
            'id': post.id,
            'title': post.title,
            'text': post.selftext,
            'score': post.score,
            'subreddit': subreddit_name
        }
        producer.send('reddit_posts', value=data)
        print(f"Publicado: {post.title}")
        # Pausa aleatoria corta entre posts para evitar rate limit
        time.sleep(random.uniform(0.5, 1.5))
    producer.flush()

if __name__ == '__main__':
    subreddits = [
        'ComidaMexicana', 'MealPrepSunday', 'SpanishFood', 'cocina', 'recetasfaciles',
        'comidacasera', 'snackshispanos', 'comidaescolar', 'instafood', 'cocineroslatinos',
        'foodhacks', 'HealthyFood', 'FoodPorn', 'EasyMeals', 'CookingForBeginners',
        'QuickRecipes', 'FoodRecipes', 'Tasty', 'Yummy', 'DeliciousFood', 'FoodLovers',
        'HomeCooking', 'CulinaryArts', 'Gourmet', 'Foodies', 'FoodPhotography',
        'AsianFood', 'ItalianFood'
    ]

    print("\n⏳ Obteniendo nuevos posts...")

    while True:
        for sub in subreddits:
            try:
                print(f"\n📡 Extrayendo de r/{sub} ...")
                produce_from_subreddit(sub, limit=50)
                # Pausa más larga entre subreddits
            except Forbidden:
                print(f"🚫 r/{sub} es privado o requiere permisos. Saltando...")
            except (RequestException, ResponseException, ServerError) as e:
                print(f"⚠️ Error temporal con r/{sub}: {e}. Reintentando en 5s...")
                time.sleep(5)
            except Exception as e:
                print(f"❌ Error inesperado con r/{sub}: {e}")
                time.sleep(5)
        
        print("✅ Ciclo completado. Esperando antes de repetir...")
        time.sleep(random.uniform(60, 120))
