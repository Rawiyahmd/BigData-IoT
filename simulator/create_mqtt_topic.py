from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

BROKER = "100.106.93.85:9092"
TOPIC = "medical_sensors_mqtt_test"

admin = KafkaAdminClient(
    bootstrap_servers=BROKER,
    security_protocol="PLAINTEXT",
    client_id="medipulse_student1"
)

try:
    topic = NewTopic(
        name=TOPIC,
        num_partitions=3,
        replication_factor=1
    )

    try:
        admin.create_topics(new_topics=[topic])
        print("Topic creation requested successfully")
    except TopicAlreadyExistsError:
        print("Topic already exists")

    result = admin.describe_topics([TOPIC])[0]
    partitions = result["partitions"]

    print("=" * 50)
    print("MEDIPULSE - KAFKA TOPIC VERIFICATION")
    print("=" * 50)
    print("Broker:", BROKER)
    print("Topic:", result["name"])
    print("Partitions:", len(partitions))

    for p in partitions:
        print("Partition:", p["partition_index"],
              "| Leader:", p["leader_id"],
              "| Replicas:", p["replica_nodes"])

    valid = (
        result["name"] == TOPIC
        and len(partitions) == 3
        and all(len(p["replica_nodes"]) == 1 for p in partitions)
        and all(p["leader_id"] >= 0 for p in partitions)
    )

    print("TOPIC VERIFIED" if valid else "VERIFICATION REQUIRED")

finally:
    admin.close()

