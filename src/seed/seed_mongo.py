"""Seed MongoDB with app event logs that have real schema drift."""
import copy
import random
from datetime import datetime, timedelta

from pymongo import MongoClient
from faker import Faker

from src.config import MONGO_URI, MONGO_DB, MONGO_COLLECTION, N_APP_EVENTS, N_CUSTOMERS, SEED

fake = Faker("en_IN")
Faker.seed(SEED)
random.seed(SEED)

EVENTS  = ["app_open", "login", "loan_calculator", "emi_check",
           "profile_view", "kyc_upload", "offer_viewed", "logout"]
SCREENS = ["home", "loans", "profile", "offers", "support"]
OS_LIST = ["Android", "android", "iOS", "ios"]


def build_event(i: int, customer_ids):
    # 5% orphans: app users with no banking relationship
    if random.random() < 0.05:
        cid = f"CUST_9{random.randint(1000, 9999)}"
    else:
        cid = random.choice(customer_ids)

    ts = datetime.now() - timedelta(days=random.randint(0, 365),
                                    minutes=random.randint(0, 1440))

    doc = {
        "event_id": f"EVT{i:07d}",
        "customer_id": cid,
        "event_type": random.choice(EVENTS),
        "screen": random.choice(SCREENS),
        "session_id": fake.uuid4(),
    }

    # Timestamp arrives three different ways. Classic mobile SDK problem.
    r = random.random()
    if r < 0.15:
        doc["timestamp"] = int(ts.timestamp())        # epoch seconds
    elif r < 0.25:
        doc["timestamp"] = ts.isoformat()             # ISO string
    else:
        doc["timestamp"] = ts                         # native BSON date

    # device: object / missing / plain string. Genuine schema drift.
    r = random.random()
    if r < 0.15:
        pass                                          # field absent entirely
    elif r < 0.25:
        doc["device"] = random.choice(OS_LIST)        # old SDK sent a string
    else:
        doc["device"] = {
            "os": random.choice(OS_LIST),
            "model": fake.word(),
            "app_version": random.choice(["4.1.0", "4.2.1", "5.0.0", None]),
        }

    if random.random() < 0.10:
        doc["session_duration_sec"] = random.randint(5, 1800)

    return doc


def main():
    customer_ids = [f"CUST_{i:05d}" for i in range(1, N_CUSTOMERS + 1)]

    client = MongoClient(MONGO_URI)
    coll = client[MONGO_DB][MONGO_COLLECTION]

    print("Dropping old collection...")
    coll.drop()

    docs = [build_event(i, customer_ids) for i in range(N_APP_EVENTS)]

   # 4% duplicate events: mobile retry storms are extremely common.
    # deepcopy is essential - random.sample returns references to the same
    # dicts, and insert_many stamps _id onto each dict it writes. Without
    # copying, the "duplicate" is literally the same object and Mongo
    # rejects it on the _id unique index.
    dupes = [copy.deepcopy(d) for d in random.sample(docs, k=int(len(docs) * 0.04))]
    docs.extend(dupes)
    random.shuffle(docs)

    print(f"Inserting {len(docs)} app events...")
    coll.insert_many(docs)
    coll.create_index("customer_id")

    print(f"Mongo seeded. Documents: {coll.count_documents({})}")
    client.close()


if __name__ == "__main__":
    main()