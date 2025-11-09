import csv
from pymongo import MongoClient
import numpy as np
import ast  # Para convertir strings de topics a listas

# --- Conexión a MongoDB ---
mongo = MongoClient('mongodb://localhost:27017/')
db = mongo['sna_db']
col = db['reddit_topics']

# --- Palabras clave para filtrar ---
keywords = ['comida','snack','escolar','casera','merienda','asiatico','rapido','facil','estudiante','barato','rice','sushi','onigiri','ramen','chicken','pollo','japanese','japan','japon']

# --- Función para limpiar datos antes de exportar ---
def clean_for_csv(data):
    if isinstance(data, dict):
        return {k: clean_for_csv(v) for k, v in data.items()}
    elif isinstance(data, list):
        # Convertimos listas de tuplas (como topics) a string
        return str([clean_for_csv(v) for v in data])
    elif isinstance(data, (np.float32, np.float64)):
        return float(data)
    elif isinstance(data, (np.int32, np.int64)):
        return int(data)
    else:
        return data

# --- Consulta filtrada por palabras clave ---
query = {
    '$or': [
        {'title': {'$regex': '|'.join(keywords), '$options': 'i'}},
        {'text': {'$regex': '|'.join(keywords), '$options': 'i'}}
    ]
}

docs = list(col.find(query))

# --- Procesar cada doc para extraer topic principal ---
for doc in docs:
    topics_list = []
    if 'topics' in doc:
        for t in doc['topics']:
            if isinstance(t, str):
                # Convertir string a lista
                pair = ast.literal_eval(t)
            else:
                # Ya es lista
                pair = t
            topics_list.append(pair)
        if topics_list:
            # Topic con mayor probabilidad
            doc['topic_principal'] = max(topics_list, key=lambda x: x[1])[0]
        else:
            doc['topic_principal'] = None
    else:
        doc['topic_principal'] = None

# --- Exportar a CSV ---
if docs:
    filename = 'reddit_topics_filtered.csv'
    with open(filename, 'w', newline='', encoding='utf-8') as f:
        # Cabeceras según keys del primer documento
        fieldnames = docs[0].keys()
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()

        for doc in docs:
            writer.writerow(clean_for_csv(doc))

    print(f"✅ Archivo '{filename}' creado exitosamente con {len(docs)} posts filtrados.")
else:
    print("⚠️ No se encontraron posts que coincidan con las palabras clave.")
