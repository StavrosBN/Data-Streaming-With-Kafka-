=== Project Summary and Explanation: Real-Time Traffic Analytics Pipeline ===

----------------------------------------------------------------------
1. GENERAL PROJECT DESCRIPTION
----------------------------------------------------------------------
The project implements a complete, end-to-end real-time Data Pipeline.
The objective of the application is to simulate vehicle traffic over a road network, stream the geographical and kinetic state of the vehicles instantly, 
process them live to calculate real-time traffic congestion statistics, and finally store them in a NoSQL database.

----------------------------------------------------------------------
2. ARCHITECTURE & DATA FLOW (STEP-BY-STEP)
----------------------------------------------------------------------
The architecture consists of 4 main stages, all running inside a fully isolated multi-container environment managed via Docker:

Step 1: Data Production (Traffic Simulation & Producer - run_uxsim.py)
* The UXSIM traffic simulator in Python is utilized to create a synthetic road network consisting of 14 nodes (with 4 signalized intersections) and 13 edges/links.
* The script executes the simulation, filters moving vehicles live (speed > 0), and converts the telemetry data into JSON format.
* Utilizing the kafka-python library (Producer), it streams these records into the 'vehicle_positions' topic on the Redpanda broker.

Step 2: Message Broker (Redpanda Container)
* Redpanda operates as a high-performance message broker, fully compatible with the Apache Kafka API.
* It ingests the continuous stream of raw vehicle messages from the Producer and buffers them securely in a queue, ready for consumption, ensuring zero data loss.

Step 3: Stream Processing (Apache Spark Streaming Container)
* A structured multi-container Spark Cluster (comprising a Master, a Worker, and a spark-submit-job container) handles real-time stream consumption.
* Spark Structured Streaming connects to Redpanda, reads the live JSON messages from the topic, and enforces a strict predefined structural Schema (StructType).
* It breaks down the continuous stream into discrete micro-batches and executes real-time aggregations grouped by time step (time) and road segment (link):
  - vcount: The total count of active vehicles on that specific link at that exact timestamp.
  - vspeed: The average speed of the vehicles on the link (acting as a core traffic congestion metric).
* These processed metrics are printed live to the console logs of the Spark job container.

Step 4: Data Storage (NoSQL Sink - MongoDB Container)
* Utilizing the official mongo-spark-connector, Spark writes the streaming DataFrames to MongoDB (under the 'traffic' database) using the foreachBatch method.
* The incoming data is strictly separated into 2 distinct collections:
  - raw_data: Stores the initial, raw vehicle telemetry records (coordinates x, lane position s, name, speed, etc.) in append mode to preserve historical logs.
  - stats: Stores the pre-aggregated traffic metrics computed by Spark (time, link, vcount, vspeed).
 


----------------------------------------------------------------------
3. CORE PROJECT FILES AND THEIR ROLES
----------------------------------------------------------------------
* docker-compose.yml: Defines and configures all the background containers (Redpanda, Spark Master, Spark Worker, Spark Submit Job, MongoDB) and links them within
a shared internal virtual network named 'dsnet'. It automatically handles mounting all necessary dependency files (.jar connectors) inside Spark.
* run_uxsim.py: The Producer. Executes the UXSIM traffic simulation environment, filters records, and streams vehicle data live into Redpanda.
* spark_consumer_PC.py: The Consumer. The PySpark script that ingests streams from Redpanda, performs real-time traffic aggregations, and exports them to MongoDB.

----------------------------------------------------------------------
4. WHY THIS ARCHITECTURE IS CORRECT (BIG DATA LOGIC)
----------------------------------------------------------------------
1. Loose Coupling: The Producer (UXSIM) and the Consumer (Spark) are entirely decoupled. They communicate exclusively through the Redpanda broker. If the Spark cluster stops briefly for maintenance, data is not lost; it buffers safely inside Redpanda.
2. Horizontal Scalability: Thanks to Docker orchestration, Spark, and Redpanda, if the traffic grid scaled up to millions of active vehicles, we could horizontally scale by adding more Spark Workers or Redpanda cluster nodes without rewriting the underlying application code.
3. Separation of Concerns: In MongoDB, we maintain the full raw history (valuable for future deep learning or batch analysis) while separately storing the lightweight pre-computed metrics (ready for immediate consumption by real-time visualization dashboards or maps).




----------------------------------------------------------------------
How to Run it
----------------------------------------------------------------------
1. Open a terminal on your Docker Desktop and run " docker-compose up -d "
2. Open a new terminal, name it "Redpanda" and run " docker exec -it redpanda rpk topic create vehicle_positions "
3. Open a new terminal, name it "Producer" and run " python run_uxsim.py "
4. Open a new terminal, name it "Consumer" and run " docker exec -it redpanda rpk topic consume vehicle_positions "
5. Open a new terminal, name it "Spark" and run " docker logs -f spark-job "
6. Open a new terminal. name it "MongoDB" and run " docker exec -it mongo mongosh ", after that, execute the following commands
 - use traffic
 - show collections
 - db.raw_data.findOne()
 - db.getCollection("stats").findOne()
 


