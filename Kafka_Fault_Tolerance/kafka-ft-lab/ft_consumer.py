"""
Fault tolerant consumer with gap detection
"""

from confluent_kafka import Consumer
import json
import time

CONFIG = {
    'bootstrap.servers': 'localhost:9092,localhost:9093,localhost:9094',
    'group.id': 'ft-verification-group',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False
}


class InstrumentedConsumer:

    def __init__(self):

        self.consumer = Consumer(CONFIG)

        self.consumer.subscribe(["ft-streampulse-events"])

        self.received = set()

        self.total = 0
        self.duplicates = 0
        self.errors = 0

        self.start = time.time()


    def run(self):

        print("Consumer started")

        batch = 0

        while True:

            msg = self.consumer.poll(1)

            if msg is None:
                continue

            if msg.error():
                self.errors += 1
                continue

            try:

                event = json.loads(msg.value().decode("utf-8"))

                seq = event["seq"]

                if seq in self.received:
                    self.duplicates += 1
                else:
                    self.received.add(seq)

                self.total += 1
                batch += 1

            except:
                self.errors += 1

            if batch >= 100:

                self.consumer.commit(asynchronous=False)
                batch = 0

            if self.total % 500 == 0:

                elapsed = int(time.time() - self.start)

                print("Consumed:",self.total,"Unique:",len(self.received))


    def report(self):

        print("\nCONSUMER REPORT")

        print("Total consumed:",self.total)
        print("Unique events:",len(self.received))
        print("Duplicates:",self.duplicates)
        print("Errors:",self.errors)

        if self.received:

            max_seq = max(self.received)

            expected = set(range(max_seq + 1))

            missing = expected - self.received

            print("Missing events:",len(missing))


if __name__ == "__main__":

    c = InstrumentedConsumer()

    try:
        c.run()

    except KeyboardInterrupt:
        pass

    finally:
        c.report()