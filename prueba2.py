from pymongo import MongoClient

mongo = MongoClient('mongodb://localhost:27017/')
db = mongo['sna_db']
col = db['reddit_topics']

test = {"mensaje": "Hola MongoDB"}
res = col.insert_one(test)
print(f"Insertado con id: {res.inserted_id}")

for doc in col.find():
    print(doc)
