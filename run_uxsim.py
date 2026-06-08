# https://toruseo.jp/UXsim/docs/index.html
from uxsim import *
import random
from PIL import Image
import numpy as np
import time
import json
import sys  # Προσθήκη για την υποστήριξη ορισμάτων γραμμής εντολών
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable  # Για τον χειρισμό σφαλμάτων σύνδεσης

# Παραμετροποίηση του N (Καθυστέρηση σε δευτερόλεπτα μεταξύ των αποστολών)
# Requirement: Configurable N μέσω argument ή config
if len(sys.argv) > 1:
    try:
        N_DELAY = float(sys.argv[1])
        print(f"[CONFIG]: Η καθυστέρηση N ορίστηκε από το argument σε: {N_DELAY}s")
    except ValueError:
        N_DELAY = 1.0
        print(f"[CONFIG]: Μη έγκυρο argument. Χρήση default N: {N_DELAY}s")
else:
    N_DELAY = 1.0  # Default τιμή αν δεν δοθεί όρισμα
    print(f"[CONFIG]: Δεν δόθηκε argument. Χρήση default N: {N_DELAY}s")

def convert(obj):
    if isinstance(obj, (np.integer,)): return int(obj)
    if isinstance(obj, (np.floating,)): return float(obj)
    if isinstance(obj, (np.ndarray,)): return obj.tolist()
    return obj

def simulate_traffic():
    seed = None
    W = World(
        name="",
        deltan=5,
        tmax=600,  
        print_mode=1, save_mode=0, show_mode=1,
        random_seed=seed,
        duo_update_time=600
    )
    random.seed(seed)

    # Intersection Nodes
    signal_time = 20  
    sf_1, sf_2 = 1, 2
    I1 = W.addNode("I1", 1, 0, signal=[signal_time * sf_1, signal_time * sf_2])
    I2 = W.addNode("I2", 2, 0, signal=[signal_time * sf_1, signal_time * sf_2])
    I3 = W.addNode("I3", 3, 0, signal=[signal_time * sf_1, signal_time * sf_2])
    I4 = W.addNode("I4", 4, 0, signal=[signal_time * sf_1, signal_time * sf_2])
    W1, E1 = W.addNode("W1", 0, 0), W.addNode("E1", 5, 0)
    N1, N2, N3, N4 = W.addNode("N1", 1, 1), W.addNode("N2", 2, 1), W.addNode("N3", 3, 1), W.addNode("N4", 4, 1)
    S1, S2, S3, S4 = W.addNode("S1", 1, -1), W.addNode("S2", 2, -1), W.addNode("S3", 3, -1), W.addNode("S4", 4, -1)

    # Links
    for n1, n2 in [[W1, I1], [I1, I2], [I2, I3], [I3, I4], [I4, E1]]:
        W.addLink(n2.name + n1.name, n2, n1, length=500, free_flow_speed=50, jam_density=0.2, number_of_lanes=3, signal_group=0)
    for n1, n2 in [[N1, I1], [I1, S1], [N3, I3], [I3, S3]]:
        W.addLink(n1.name + n2.name, n1, n2, length=500, free_flow_speed=30, jam_density=0.2, signal_group=1)
    for n1, n2 in [[N2, I2], [I2, S2], [N4, I4], [I4, S4]]:
        W.addLink(n2.name + n1.name, n2, n1, length=500, free_flow_speed=30, jam_density=0.2, signal_group=1)

    # Demands
    dt, demand = 30, 2
    for t in range(0, 3600, dt):
        dem = random.uniform(0, demand)
        for n1, n2 in [[N1, S1], [S2, N2], [N3, S3], [S4, N4]]:
            W.adddemand(n1, n2, t, t + dt, dem * 0.25)
        for n1, n2 in [[E1, W1], [N1, W1], [S2, W1], [N3, W1], [S4, W1]]:
            W.adddemand(n1, n2, t, t + dt, dem * 0.75)
    return W

def kafka_producer_loop(W, topic="vehicle_positions"):
    # Βασικός Χειρισμός Σφαλμάτων (Error Handling) κατά τη σύνδεση στον Broker
    try:
        print("Προσπάθεια σύνδεσης στον Redpanda Broker...")
        producer = KafkaProducer(
            bootstrap_servers="localhost:19092",
            value_serializer=lambda v: json.dumps(v).encode("utf-8")
            # Αφαιρέθηκε η προβληματική γραμμή connection_timeout_ms
        )
        print("Η σύνδεση με τον KafkaProducer ολοκληρώθηκε επιτυχώς! [OK]")
    except NoBrokersAvailable:
        print("\n[ΣΦΑΛΜΑ]: Δεν ήταν δυνατή η σύνδεση με τον Redpanda Broker στο localhost:19092.")
        return

    # Εκτέλεση της προσομοίωσης και εξαγωγή σε DataFrame
    print("Εκκίνηση προσομοίωσης UXSIM...")
    W.exec_simulation()
    df = W.analyzer.vehicles_to_pandas()
    
    time_col = 't'
    speed_col = 'v'  # Στο UXSIM η στήλη 'v' αντιπροσωπεύει την ταχύτητα (speed)
    times = sorted(df[time_col].unique())

    print(f"Έναρξη ροής δεδομένων στο topic '{topic}' με καθυστέρηση N={N_DELAY}s...")
    for t in times:
        # Απομόνωση του snapshot για τη χρονική στιγμή t
        snapshot = df[df[time_col] == t]
        
        # Φιλτράρισμα: Κρατάμε μόνο τα οχήματα που βρίσκονται σε κίνηση (speed > 0)
        moving_vehicles = snapshot[snapshot[speed_col] > 0]
        
        # Αποστολή των JSON records
        for _, row in moving_vehicles.iterrows():
            record = {k: convert(v) for k, v in row.to_dict().items()}
            producer.send(topic, record)
            
        producer.flush()  # Άμεση εκκένωση του buffer προς τον broker
        print(f"[Time {t}s]: Στάλθηκαν {len(moving_vehicles)} records οχημάτων σε κίνηση (Φιλτράρονταν {len(snapshot) - len(moving_vehicles)} σταματημένα).")
        
        # Εφαρμογή της παραμετροποιημένης καθυστέρησης Ν
        time.sleep(N_DELAY)

if __name__ == "__main__":
    W = simulate_traffic()
    kafka_producer_loop(W)
    print("Η διαδικασία παραγωγής ολοκληρώθηκε.")