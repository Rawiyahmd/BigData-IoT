import json
import unittest
from pipeline import target, measure, decode

class Tests(unittest.TestCase):
    def test_batch(self):
        rows = [decode(json.dumps(measure(i,i))) for i in range(20)]
        self.assertEqual(len({r["record_id"] for r in rows}), 20)
        self.assertEqual(len({r["patient_id"] for r in rows}), 5)
        self.assertEqual(sum(r["heart_rate"] == 135 for r in rows), 5)

    def test_invalid(self):
        r = measure(0,0)
        r["spo2"] = "wrong type"
        with self.assertRaises(ValueError):
            decode(json.dumps(r))
        del r["spo2"]
        with self.assertRaises(ValueError):
            decode(json.dumps(r))

    def test_default(self):
        self.assertIsNone(target({}))

    def test_forbidden(self):
        for name in ["medical_sensors_mqtt_test","medical_sensors","medical_sensors_load_test","medical_sensors_load_test_10k","constantes"]:
            with self.assertRaises(ValueError):
                target(dict(FORWARD="yes", KAFKA_TOPIC=name))

    def test_demo(self):
        self.assertEqual(target(dict(FORWARD="yes", KAFKA_TOPIC="medipulse_docker_demo",
                                     KAFKA_BOOTSTRAP_SERVERS="kafka:29092")),
                         ("kafka:29092","medipulse_docker_demo"))

if __name__ == "__main__":
    unittest.main(verbosity=2)
